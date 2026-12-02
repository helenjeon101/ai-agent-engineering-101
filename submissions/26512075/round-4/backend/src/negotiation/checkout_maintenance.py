"""Recover unissued reservations and consume direct checkouts from the official market ledger."""
import asyncio
from contextlib import asynccontextmanager
import hashlib
import logging
import os

import httpx
import psycopg

from checkout_service import market


def expire_reservations(conn):
    with conn.transaction():
        conn.execute("""DELETE FROM public.checkout_request_nonce
                        WHERE expires_at <= extract(epoch FROM clock_timestamp()) * 1000""")
        trades = conn.execute("""SELECT g.trade_id FROM public.negotiation_grant g
            WHERE g.revoked_at IS NULL AND g.fingerprint IS NOT NULL
              AND g.expires_at <= extract(epoch FROM clock_timestamp())
              AND NOT EXISTS (SELECT 1 FROM public.negotiation_checkout c WHERE c.trade_id=g.trade_id)
            ORDER BY g.expires_at,g.trade_id LIMIT 200 FOR UPDATE OF g SKIP LOCKED""").fetchall()
        # Recheck issuance in a fresh READ COMMITTED snapshot after locking the grants.
        restored = conn.execute("""UPDATE public.negotiation_grant g SET revoked_at=clock_timestamp(),fingerprint=NULL
            WHERE trade_id=ANY(%s) AND NOT EXISTS (SELECT 1 FROM public.negotiation_checkout c
                                                   WHERE c.trade_id=g.trade_id) RETURNING sku,quantity""",
                                ([row[0] for row in trades],)).fetchall()
        for sku, quantity in sorted(restored):
            conn.execute("UPDATE public.inventory SET stock=stock+%s WHERE sku=%s", (quantity, sku))
        return len(restored)


def reconcile_page(conn, base, scope):
    with conn.transaction():
        conn.execute("""INSERT INTO public.checkout_ledger_cursor(market,chain,seller)
                        VALUES (%s,%s,%s) ON CONFLICT DO NOTHING""", scope)
        cursor = conn.execute("""SELECT seq FROM public.checkout_ledger_cursor
            WHERE (market,chain,seller)=(%s,%s,%s) FOR UPDATE""", scope).fetchone()[0]
        response = httpx.get(base.rstrip("/") + "/api/ledger", params={"after": cursor}, timeout=3)
        response.raise_for_status()
        rows = response.json()
        if not isinstance(rows, list):
            raise ValueError("invalid market ledger page")
        for row in rows:
            if (not isinstance(row, dict) or type(row.get("seq")) is not int or row["seq"] != cursor + 1
                    or not isinstance(row.get("data"), dict) or not isinstance(row.get("kind"), str)):
                raise ValueError("incomplete market ledger page")
            cursor = row["seq"]
            data = row["data"]
            if row["kind"] != "settle" or not isinstance(data.get("unit"), str):
                continue
            saved = conn.execute("""SELECT trade_id, artifact->>'checkout_jwt' FROM public.negotiation_checkout
                WHERE route='jwt' AND inventory_unit=%s AND direct_settled_seq IS NULL""", (data["unit"],)).fetchone()
            if not saved:
                continue
            trade, token = saved
            digest = market.b64url(hashlib.sha256(token.encode()).digest())
            # Historical settlements must still match after JWT expiry or local cancellation.
            payload = market.jwt_payload(token, scope[2])
            if (not isinstance(payload, dict) or digest != data.get("checkout_hash")
                    or not isinstance(data.get("order"), str) or not data["order"]
                    or payload["shop_url"].rstrip("/") != data.get("shop")
                    or type(data.get("amount")) is not int or payload["price"] != data["amount"]
                    or payload["item"] != data.get("item") or payload["unit"] != data["unit"]):
                continue
            conn.execute("""UPDATE public.negotiation_checkout SET direct_settled_seq=%s,direct_settled_order=%s
                WHERE trade_id=%s AND direct_settled_seq IS NULL""", (cursor, data["order"], trade))
        if rows:
            conn.execute("""UPDATE public.checkout_ledger_cursor SET seq=%s
                WHERE (market,chain,seller)=(%s,%s,%s)""", (cursor, *scope))
        return len(rows)


def maintenance_pass(ctx):
    with psycopg.connect(os.environ["R4_PG_DSN"], autocommit=True, connect_timeout=3) as conn:
        seller = market.maroo.normalize_address(ctx["addresses"]["shop"])
        if not seller or seller != market.maroo.normalize_address(os.environ["R4_SELLER_ADDRESS"]):
            raise ValueError("unexpected shop identity")
        released = expire_reservations(conn)
        rows = reconcile_page(conn, ctx["market"], (os.environ["R4_MARKET_ID"], int(os.environ["R4_CHAIN_ID"]), seller))
        return rows == 500 or released == 200


def attach_maintenance(app, ctx):
    original = app.router.lifespan_context

    @asynccontextmanager
    async def lifespan(application):
        stop = asyncio.Event()

        async def worker():
            while not stop.is_set():
                try:
                    if await asyncio.to_thread(maintenance_pass, ctx):
                        continue
                except (KeyError, ValueError, OSError, psycopg.Error, httpx.HTTPError) as error:
                    logging.getLogger(__name__).warning("Checkout maintenance retry (%s)", type(error).__name__)
                try:
                    await asyncio.wait_for(stop.wait(), timeout=5)
                except TimeoutError:
                    pass

        async with original(application) as state:
            task = asyncio.create_task(worker())
            try:
                yield state
            finally:
                stop.set()
                await task
    app.router.lifespan_context = lifespan
