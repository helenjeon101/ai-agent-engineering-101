import assert from 'node:assert/strict';
import { randomBytes, randomUUID } from 'node:crypto';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { NestFactory } from '@nestjs/core';
import { Kafka } from 'kafkajs';
import { Pool } from 'pg';
import { signSyntheticContract } from '../../dist/contracts/synthetic-contract.fixture.js';
import { PaymentWorkflowService } from '../../dist/payment/payment-workflow.service.js';

async function waitFor(description, predicate) {
  const deadline = Date.now() + 30000;
  while (!(await predicate())) {
    assert.ok(Date.now() < deadline, description);
    await delay(100);
  }
}

await test('Nest worker publishes checkout and commits the group offset only after aggregation', async t => {
  const id = randomUUID();
  const topic = 'test-payment-' + id;
  const groupId = 'test-aggregates-' + id;
  const keys = { buyer: randomBytes(32).toString('hex'), seller: randomBytes(32).toString('hex') };
  process.env.PAYMENT_SIMULATION_KEYS = JSON.stringify(keys);
  process.env.PAYMENT_KAFKA_TOPIC = topic;
  process.env.PAYMENT_KAFKA_GROUP = groupId;
  const admin = new Kafka({ brokers: process.env.KAFKA_BROKERS.split(',') }).admin();
  await admin.connect();
  const db = new Pool({ connectionString: process.env.PAYMENT_DATABASE_URL });
  let app;
  let created = false;
  async function groupOffset() {
    const [result] = await admin.fetchOffsets({ groupId, topics: [topic] });
    return result.partitions[0].offset;
  }
  try {
    created = await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 1 }] });
    assert.ok(created);
    const { AppModule } = await import('../../dist/app.module.js');
    app = await NestFactory.create(AppModule, { abortOnError: false, logger: ['warn', 'error'] });
    const workflow = app.get(PaymentWorkflowService);
    const agreement = {
      agreementId: id, contractId: id, buyer: 'buyer', seller: 'seller', amount: 1000,
      currency: 'credits', agreedAt: new Date().toISOString(),
    };
    const heldId = randomUUID();
    const held = { ...agreement, agreementId: heldId, contractId: heldId };
    await workflow.checkout({
      agreement: held, wrapper: signSyntheticContract(held, keys),
      mandate: { auto_limit: 1000, trusted: ['seller'], blocked: [] },
    });
    await db.query(`INSERT INTO public.payment_outbox_holds(event_id)
      SELECT event_id FROM public.transaction_events WHERE txn_id=$1 AND event_type='settled'`, [heldId]);
    await workflow.refund(heldId);
    await app.listen(0, '127.0.0.1');
    const gate = await db.connect();
    try {
      await gate.query('BEGIN');
      await gate.query('LOCK TABLE public.payment_event_aggregates IN SHARE MODE');
      const before = await groupOffset();
      const checkout = await workflow.checkout({
        agreement, wrapper: signSyntheticContract(agreement, keys),
        mandate: { auto_limit: 1000, trusted: ['seller'], blocked: [] },
      });
      assert.equal(checkout.status, 'settled');
      await waitFor('consumer did not reach aggregate write', async () => {
        const { rowCount } = await db.query(`SELECT 1 FROM pg_locks
          WHERE relation = 'public.payment_event_aggregates'::regclass AND NOT granted`);
        return rowCount > 0;
      });
      assert.equal((await db.query('SELECT * FROM public.processed_events WHERE consumer_name=$1', [groupId])).rowCount, 0);
      assert.equal(await groupOffset(), before);
      t.diagnostic('Aggregate INSERT blocked: no processed event visible; Kafka group offset ' + before);
    } finally {
      try { await gate.query('ROLLBACK'); } finally { gate.release(); }
    }

    await waitFor('settlement offset not committed', async () => (await groupOffset()) === '1');
    const totals = async () => (await db.query(
      'SELECT settled_count, refunded_count FROM public.payment_event_aggregates WHERE consumer_name=$1', [groupId],
    )).rows;
    assert.deepEqual(await totals(), [{ settled_count: '1', refunded_count: '0' }]);
    // Sequence increments survive rollbacks, so we can observe a real failed refund INSERT/UPDATE.
    await db.query("CREATE SEQUENCE worker_refund_failures");
    await db.query(`ALTER TABLE public.payment_event_aggregates ADD CONSTRAINT test_refund_failure
      CHECK (refunded_count = 0 OR nextval('worker_refund_failures') < 0)`);
    await workflow.refund(id);
    await waitFor('no rolled-back refund attempt observed', async () =>
      (await db.query('SELECT is_called FROM worker_refund_failures')).rows[0].is_called);
    assert.equal(await groupOffset(), '1');
    assert.deepEqual(await totals(), [{ settled_count: '1', refunded_count: '0' }]);
    assert.equal((await db.query('SELECT event_id FROM public.processed_events WHERE consumer_name=$1', [groupId])).rowCount, 1);
    t.diagnostic('Refund transaction rolled back: group offset remains 1');
    await db.query('ALTER TABLE public.payment_event_aggregates DROP CONSTRAINT test_refund_failure');
    await waitFor('refund offset not committed', async () => (await groupOffset()) === '2');
    assert.deepEqual(await totals(), [{ settled_count: '1', refunded_count: '1' }]);
    const { rows } = await db.query(`SELECT e.event_type, o.published_at IS NOT NULL AS published
      FROM public.transaction_events e JOIN public.outbox_events o USING (event_id)
      JOIN public.processed_events p USING (event_id) WHERE e.txn_id=$1 AND p.consumer_name=$2
      ORDER BY e.event_type`, [id, groupId]);
    assert.deepEqual(rows, [{ event_type: 'refunded', published: true }, { event_type: 'settled', published: true }]);
    const preserved = await db.query(`SELECT attempts, published_at FROM public.outbox_events
      JOIN public.transaction_events USING(event_id) WHERE txn_id=$1`, [heldId]);
    assert.deepEqual(preserved.rows, Array(2).fill({ attempts: 0, published_at: null }));
    t.diagnostic('DB committed: settled_count=1 at offset 1; refunded_count=1 at offset 2');
  } finally {
    try {
      await app?.close();
      if (created) {
        await admin.deleteGroups([groupId]);
        await admin.deleteTopics({ topics: [topic] });
      }
    } finally {
      await Promise.all([db.end(), admin.disconnect()]);
    }
  }
});
