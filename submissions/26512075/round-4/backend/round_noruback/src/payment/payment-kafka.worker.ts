import {
  Injectable, Logger, type BeforeApplicationShutdown, type OnApplicationBootstrap,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Kafka, Partitioners, type Consumer, type Producer } from 'kafkajs';
import { setTimeout as delay } from 'node:timers/promises';
import { OUTBOX_PUBLISH_TIMEOUT_MS } from '../outbox/outbox-publisher.js';
import { OutboxService } from '../outbox/outbox.service.js';
import { PaymentEventConsumer } from './consumers/payment-event.consumer.js';

@Injectable()
export class PaymentKafkaWorker implements OnApplicationBootstrap, BeforeApplicationShutdown {
  private readonly logger = new Logger(PaymentKafkaWorker.name);
  private producer?: Producer;
  private consumer?: Consumer;
  private publishing?: Promise<void>;
  private readonly shutdown = new AbortController();

  constructor(
    private readonly config: ConfigService,
    private readonly outbox: OutboxService,
    private readonly events: PaymentEventConsumer,
  ) {}

  async onApplicationBootstrap(): Promise<void> {
    const brokers = this.config.get<string>('KAFKA_BROKERS')?.split(',').map(b => b.trim()).filter(Boolean);
    if (!brokers?.length) return;

    const topic = this.config.get<string>('PAYMENT_KAFKA_TOPIC') ?? 'payment-events';
    const groupId = this.config.get<string>('PAYMENT_KAFKA_GROUP') ?? 'payment-aggregates';
    const kafka = new Kafka({ clientId: 'round-noruback', brokers });
    const producer = this.producer = kafka.producer({
      createPartitioner: Partitioners.DefaultPartitioner, retry: { retries: 0 },
    });
    const consumer = this.consumer = kafka.consumer({ groupId });
    try {
      await producer.connect();
      await consumer.connect();
      await consumer.subscribe({ topics: [topic], fromBeginning: true });
      await consumer.run({
        autoCommit: false,
        eachBatchAutoResolve: false,
        eachBatch: async context => {
          const { batch } = context;
          for (const message of batch.messages) {
            if (this.shutdown.signal.aborted || !context.isRunning() || context.isStale()) return;
            try {
              if (!message.value) throw new Error('Empty payment event');
              const envelope: unknown = JSON.parse(message.value.toString('utf8'));
              await this.events.consume(groupId, envelope);
            } catch {
              this.logger.error(`Payment event failed at ${batch.topic}/${batch.partition}/${message.offset}; retrying`);
              // An unresolved offset is fetched again, including after restart.
              await delay(1000);
              await context.heartbeat();
              return;
            }

            await context.heartbeat();
            if (!context.isRunning() || context.isStale()) return;
            await consumer.commitOffsets([{
              topic: batch.topic, partition: batch.partition, offset: (BigInt(message.offset) + 1n).toString(),
            }]);
            context.resolveOffset(message.offset);
          }
        },
      });

      this.publishing = this.outbox.publishUntilStopped({
        publish: async message => {
          await producer.send({
            topic, acks: -1, timeout: OUTBOX_PUBLISH_TIMEOUT_MS,
            messages: [{ key: message.payload.contract_id, value: JSON.stringify(message) }],
          });
        },
      }, this.shutdown.signal);
      this.logger.log(`Payment worker started for topic ${topic} and group ${groupId}`);
    } catch (error) {
      await this.beforeApplicationShutdown();
      throw error;
    }
  }

  async beforeApplicationShutdown(): Promise<void> {
    this.shutdown.abort();
    await this.publishing;
    await Promise.all([this.consumer?.disconnect(), this.producer?.disconnect()]);
  }
}
