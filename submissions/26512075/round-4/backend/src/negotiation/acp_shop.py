"""Seller-side ACP sessions bound to a signed buyer request and a PostgreSQL checkout."""
import asyncio
import hashlib
import json
import os
import time

import httpx
from psycopg import AsyncConnection
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from starlette.responses import JSONResponse

from checkout_service import market, session_matches
from negotiation import ADDRESS, verified

KitAcpShop = market.AcpShop
BASE = "acp/checkout_sessions"


def request_proof(method, path, body, seller, buyer, expires):
    return dict(protocol="r4-acp/1", market=os.environ["R4_MARKET_ID"], chain=int(os.environ["R4_CHAIN_ID"]),
                seller=seller.lower(), buyer=buyer, method=method, path="/" + path,
                body_sha256=hashlib.sha256(body).hexdigest(), expires=expires)


def authorized_buyer(req, path, body, seller):
    buyer = req.headers.get("x-r4-buyer", "")
    expiry = req.headers.get("x-r4-expires", "")
    if not ADDRESS.fullmatch(buyer) or not (expiry.isascii() and expiry.isdigit() and len(expiry) <= 12):
        return None
    now = time.time()
    expires = int(expiry)
    if not now < expires <= now + 120:
        return None
    proof = request_proof(req.method, path, body, seller, buyer, expires)
    return buyer if verified(proof, req.headers.get("x-r4-signature"), buyer) else None


def conflict():
    return JSONResponse({"error": "checkout unavailable"}, status_code=409)


def session_response(session, status=200):
    result = dict(session)
    if result["status"] != "ready_for_payment":
        result.pop("checkout_jwt", None)
    return JSONResponse(result, status_code=status)


async def save(conn, trade, session):
    await conn.execute("UPDATE public.negotiation_checkout SET acp_session=%s WHERE trade_id=%s",
                       (Jsonb(session), trade))


async def lock_checkout(conn, buyer, receipt, sid):
    selector = "c.artifact = %s" if sid is None else "c.acp_session->>'id' = %s"
    value = Jsonb({"receipt": receipt}) if sid is None else sid
    cursor = await conn.execute("""
        SELECT c.trade_id, c.artifact, c.inventory_unit, c.acp_session, g.expires_at
        FROM public.negotiation_checkout c JOIN public.negotiation_grant g USING (trade_id)
        WHERE c.buyer=%s AND c.route='receipt' AND g.revoked_at IS NULL AND g.quantity=1
          AND c.offer_version=COALESCE(g.offer_version,g.trade_id)
          AND (c.task_id,c.buyer,c.context_id,c.inventory_unit,c.expires_at)
            = (g.task_id,g.buyer,g.context_id,g.inventory_unit,g.expires_at)
          AND c.artifact->'receipt'->>'item'=g.sku
          AND c.artifact->'receipt'->'price'=to_jsonb(g.unit_price)
          AND """ + selector + " FOR UPDATE OF g,c", (buyer, value))
    row = await cursor.fetchone()
    return row if row and row["expires_at"] > time.time() else None


def valid_payment(pay, buyer, token):
    if not isinstance(pay, dict) or not isinstance(pay.get("order"), str) or not pay["order"]:
        return False
    for name in ("checkout_mandate", "payment_mandate"):
        envelope = pay.get(name)
        mandate = envelope.get("mandate") if isinstance(envelope, dict) else None
        if (not isinstance(mandate, dict) or mandate.get("order") != pay["order"]
                or not verified(mandate, envelope.get("sig"), buyer)):
            return False
    return pay["checkout_mandate"]["mandate"].get("checkout_jwt") == token


class GrantCheckedAcpShop(KitAcpShop):
    def card(self, public):
        card = super().card(public)
        card["authentication"] = {"protocol": "r4-acp/1", "headers": ["X-R4-Buyer", "X-R4-Expires", "X-R4-Signature"]}
        return card

    async def handle(self, req, path, body, public):
        if path == ".well-known/acp.json":
            return await super().handle(req, path, body, public)
        parts = path.split("/")
        if (parts[:2] != BASE.split("/") or len(parts) not in (2, 3, 4)
                or len(parts) == 4 and parts[3] not in ("complete", "cancel")):
            return JSONResponse({"error": "unknown ACP path"}, status_code=404)
        if req.method != ("GET" if len(parts) == 3 else "POST"):
            return JSONResponse({"error": "method not allowed"}, status_code=405)
        buyer = authorized_buyer(req, path, body, self.pub)
        if not buyer:
            return JSONResponse({"error": "buyer signature required"}, status_code=401)
        try:
            data = json.loads(body or b"{}")
        except (ValueError, UnicodeError):
            data = None
        if not isinstance(data, dict):
            return JSONResponse({"error": "expected a JSON object"}, status_code=400)
        sid = parts[2] if len(parts) >= 3 else None
        receipt = data.get("receipt")
        if sid is None and (not isinstance(receipt, dict) or not market.verify_seller(self.pub, receipt)):
            return conflict()

        async with await AsyncConnection.connect(os.environ["R4_PG_DSN"], row_factory=dict_row,
                                                 autocommit=True) as conn:
            async with conn.transaction():
                row = await lock_checkout(conn, buyer, receipt, sid)
                if not row or not market.verify_seller(self.pub, row["artifact"]["receipt"]):
                    return conflict()
                session = row["acp_session"]
                if session and session.get("id") and not session_matches(
                        session, row["artifact"]["receipt"], self.pub, public, row["inventory_unit"]):
                    return conflict()
                if sid is None:
                    return await self.create_session(conn, row, data, public)
                if len(parts) == 3:
                    return session_response(session)
                if parts[3] == "cancel":
                    if session["status"] not in ("ready_for_payment", "canceled"):
                        return conflict()
                    session["status"] = "canceled"
                    await save(conn, row["trade_id"], session)
                    return session_response(session)
                if session["status"] == "completed":
                    return session_response(session)
                if session["status"] != "ready_for_payment":
                    return conflict()
                pay = data.get("payment_data")
                if not valid_payment(pay, buyer, session["checkout_jwt"]):
                    return JSONResponse({"error": "invalid buyer mandates"}, status_code=403)
                # Commit the order before contacting the market. A lost reply must not trigger another settlement.
                session.update(status="settling", settlement_order=pay["order"])
                await save(conn, row["trade_id"], session)
            async with conn.transaction():
                row = await lock_checkout(conn, buyer, None, sid)
                if not row:
                    return conflict()
                response = await self.settle_session(conn, row, pay)
            if response.status_code == 200 and self.md:
                await asyncio.to_thread(market.refresh_inventory, self.market, self.md)
            return response

    async def create_session(self, conn, row, data, public):
        receipt = row["artifact"]["receipt"]
        if data.get("line_items") != [{"id": receipt["item"], "quantity": 1}]:
            return conflict()
        existing = row["acp_session"]
        if existing and existing["status"] == "legacy_unverified":
            return JSONResponse({"error": "legacy checkout requires reconciliation"}, status_code=409)
        if existing:
            return session_response(existing) if existing["status"] == "ready_for_payment" else conflict()
        # The kit builds the official JWT; its transient dictionaries are private to this call.
        kit = KitAcpShop(self.key, self.market, self.md)
        kit.terms[receipt["task"]] = {**self.terms.get(receipt["task"], {}), "unit": row["inventory_unit"]}
        response = await kit.create(data, public)
        if response.status_code != 201:
            return response
        session = json.loads(response.body)
        if (not session_matches(session, receipt, self.pub, public, row["inventory_unit"])
                or row["expires_at"] <= time.time()):
            return conflict()
        await save(conn, row["trade_id"], session)
        return session_response(session, 201)

    async def settle_session(self, conn, row, pay):
        session = row["acp_session"]
        request = {k: pay[k] for k in ("order", "checkout_mandate", "payment_mandate")}
        request["checkout_jwt"] = session["checkout_jwt"]
        try:
            response = await asyncio.to_thread(self.market.call, "POST", "/api/settle", "shop", json=request)
            if response.status_code in (400, 401, 403, 422):
                session.update(status="ready_for_payment")
                session.pop("settlement_order")
                await save(conn, row["trade_id"], session)
                return JSONResponse({"error": "market refused settlement"}, status_code=402)
            result = response.json() if response.status_code == 200 else {}
        except (httpx.HTTPError, OSError, ValueError):
            result = {}
        if not isinstance(result, dict) or not isinstance(result.get("mandate_receipt"), dict):
            return JSONResponse({"error": "settlement result pending reconciliation"}, status_code=503)
        session.update(status="completed", order={"status": "confirmed", "mandate_receipt": result["mandate_receipt"]})
        await save(conn, row["trade_id"], session)
        return session_response(session)


if __name__ == "__main__":
    market.AcpShop = GrantCheckedAcpShop
    market.main()
