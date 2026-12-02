"""Run this submission's seller with the standard Round 4 agent_kit CLI arguments."""
import asyncio
import json
import os
import re
from pathlib import Path
import subprocess
import sys
import time

import httpx
import psycopg
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import JSONResponse, Response

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT.parents[2] / "scripts" / "round4"))
sys.path.insert(0, str(ROOT / "backend/src/negotiation"))
import agent_kit
from acp_shop import GrantCheckedAcpShop
from checkout_maintenance import attach_maintenance
from market_offer import QUOTE_PROTOCOL, quote_response
from negotiation import ADDRESS, MAX_PRICE, integer, verified

kit_agent_app = agent_kit.agent_app
PROTOCOL = "r4-checkout/1"


class ShopSigner(agent_kit.Signer):
    """Only the trusted checkout host receives the capability for seller checkout signatures."""
    def checkout_grant(self):
        cap = super().grant("checkout-service", {"identity": ["shop"], "wallet": ["sign", "sign_jwt"]}, 30)
        self.caps[cap]["checkout_service"] = True
        return cap

    def do(self, req):
        obj = req.get("obj")
        receipt = req.get("op") == "sign" and isinstance(obj, dict) and set(obj) == set(agent_kit.mk.RECEIPT_KEYS)
        if req.get("role") == "shop" and (req.get("op") == "sign_jwt" or receipt):
            if not self.caps.get(req.get("cap"), {}).get("checkout_service"):
                raise PermissionError("Seller checkout requires the negotiation grant service")
        return super().do(req)


def authenticate(command, message, ctx):
    proof = command.get("action")
    if not isinstance(proof, dict):
        return None
    buyer = proof.get("buyer")
    intent = proof.get("intent")
    offer = proof.get("offer")
    if not isinstance(buyer, str) or not ADDRESS.fullmatch(buyer):
        return None
    if intent not in ("confirm", "cancel", "change_item") or proof.get("route") not in ("jwt", "receipt"):
        return None
    if not isinstance(offer, dict) or set(offer) != {"taskId", "item", "price", "unit", "version", "expiresAt"}:
        return None
    if any(not isinstance(offer[k], str) or not offer[k].strip() for k in ("taskId", "item", "unit", "version")):
        return None
    if not integer(offer["price"], 1, MAX_PRICE) or not integer(offer["expiresAt"], 1, 2**53-1):
        return None
    if offer["expiresAt"] <= time.time() * 1000:
        return None
    expected = {"protocol": PROTOCOL, "seller": ctx["addresses"]["shop"].lower(), "market": os.environ["R4_MARKET_ID"],
                "chain": int(os.environ["R4_CHAIN_ID"]), "contextId": message.get("contextId"),
                "taskId": message.get("taskId"), "messageId": message.get("messageId")}
    if (any(not isinstance(message.get(k), str) or not message[k].strip() for k in ("taskId", "contextId", "messageId"))
            or offer.get("taskId") != expected["taskId"] or any(proof.get(k) != v for k, v in expected.items())):
        return None
    fields = set(expected) | {"buyer", "intent", "route", "offer"}
    if intent == "confirm" and proof["route"] == "jwt":
        fields.update(("nonce", "proofExpiresAt"))
        nonce, expiry = proof.get("nonce"), proof.get("proofExpiresAt")
        now_ms = time.time() * 1000
        if (not isinstance(nonce, str) or not re.fullmatch(r"[0-9a-f]{32}", nonce)
                or type(expiry) is not int or not now_ms < expiry <= now_ms + 120_000):
            return None
    if set(proof) != fields or type(proof["chain"]) is not int:
        return None
    return proof if verified(proof, command.get("signature"), buyer) else None


def checkout(request, command, mind, ctx):
    message = request["params"]["message"]
    proof = authenticate(command, message, ctx)
    if proof is None:
        return {"jsonrpc":"2.0", "id":request.get("id"),
                "error":{"code":-32001, "message":"Valid buyer checkout authorization required"}}
    buyer, intent = proof["buyer"], proof["intent"]
    task, context, mid = (message[k] for k in ("taskId", "contextId", "messageId"))
    with psycopg.connect(os.environ["R4_PG_DSN"]) as conn:
        row = conn.execute("""SELECT g.sku,g.unit_price,g.inventory_unit,COALESCE(g.offer_version,g.trade_id),g.expires_at,
                 c.message_id,c.route FROM negotiation_grant g LEFT JOIN negotiation_checkout c USING (trade_id)
                 WHERE g.task_id=%s AND g.context_id=%s AND g.buyer=%s AND g.revoked_at IS NULL""",
                           (task, context, buyer)).fetchone()
        if row and intent == "confirm" and proof["route"] == "jwt":
            used = conn.execute("""INSERT INTO public.checkout_request_nonce (buyer, nonce, expires_at)
                SELECT %s, %s, %s::bigint WHERE %s::bigint > extract(epoch from clock_timestamp()) * 1000
                ON CONFLICT DO NOTHING RETURNING nonce""",
                (buyer, proof["nonce"], proof["proofExpiresAt"], proof["proofExpiresAt"])).fetchone()
            if not used:
                return {"jsonrpc": "2.0", "id": request.get("id"),
                        "error": {"code": -32001, "message": "Sign a fresh checkout request using the same messageId"}}
    offer = None if row is None else dict(taskId=task, item=row[0], price=row[1], unit=row[2],
                                          version=row[3], expiresAt=row[4]*1000)
    decision = {"intent": intent, "confirmedOffer": proof["offer"]}
    replay = row and row[5:] == (mid, proof["route"])
    if intent == "confirm" and offer and offer == proof["offer"] and not replay:
        event = mind.deliver(agent_kit.Event("a2a", f"authenticated buyer {buyer}",
            "Review the confirmed seller offer. Use reply with data.intent=confirm only if you accept it.",
            {"offer": offer}, task))
        if not event.done.wait(agent_kit.A2A_WAIT):
            event.done.set()
        data = (event.answer or {}).get("data")
        if not isinstance(data, dict) or data.get("intent") != "confirm":
            decision = {"intent": "inquiry", "replyText": (event.answer or {}).get("reply") or "구매 확정을 보류했습니다."}

    if "proofExpiresAt" in proof and proof["proofExpiresAt"] <= time.time() * 1000:
        return {"jsonrpc": "2.0", "id": request.get("id"),
                "error": {"code": -32001, "message": "Checkout authorization expired; sign a fresh request"}}
    signer = ctx["signer"]
    cap = signer.checkout_grant() if decision["intent"] == "confirm" and offer == proof["offer"] else None
    try:
        kit = {k: ctx[k] for k in ("name", "market", "shop_url", "addresses")}
        kit.update(tokens={"shop": ctx["tokens"]["shop"]}, signer=signer.url, cap=cap)
        rpc = {"id": request.get("id"), "params": {"message": {"taskId": task, "messageId": mid, "parts": []}}}
        args = {"request": rpc, "decision": decision, "services": {"contextId": context, "kit": kit},
                "seller": {"authenticatedBuyer": buyer, "taskId": task, "actionVersion": proof["offer"]["version"],
                           "offer": offer, "route": proof["route"]}}
        result = subprocess.run(["node", str(ROOT / "backend/src/negotiation/dispatch.mts")],
                                input=json.dumps(args), text=True, capture_output=True, check=True, timeout=50,
                                env={**os.environ, "R4_PYTHON": sys.executable})
        response = json.loads(result.stdout)
        task_result = response["result"]
        task_result["contextId"] = context
        task_result["status"]["message"].update(taskId=task, contextId=context)
        return {**response, "result": {"task": task_result}}
    finally:
        if cap:
            signer.revoke(cap)


def contains_checkout(task):
    for artifact in task.get("artifacts", []):
        for part in artifact.get("parts", []):
            data = part.get("data")
            if isinstance(data, dict) and (
                {"checkout_jwt", "receipt", "sig_seller"}.intersection(data) or data.get("kind") == "no_checkout"
            ):
                return True
    return False


def configure_checkout(ctx):
    """Explicit environment settings take precedence over local inventory configuration."""
    names = ("R4_PG_DSN", "R4_MARKET_ID", "R4_CHAIN_ID", "R4_SELLER_ADDRESS")
    local = {}
    config_file = ROOT / "backend/.env"
    if any(not os.environ.get(k) for k in names) and config_file.is_file():
        from dotenv import dotenv_values
        local = dotenv_values(config_file, interpolate=False)
    values = {k: os.environ.get(k) or local.get(k) for k in names}
    if not values["R4_PG_DSN"] and local.get("DB_PASSWORD"):
        from psycopg.conninfo import make_conninfo
        values["R4_PG_DSN"] = make_conninfo(host=local.get("DB_HOST") or "127.0.0.1",
                                            port=local.get("DB_PORT") or "5433",
                                            dbname=local.get("DB_DATABASE") or "round4",
                                            user=local.get("DB_USERNAME") or "round4",
                                            password=local["DB_PASSWORD"])
    values["R4_MARKET_ID"] = values["R4_MARKET_ID"] or ctx["market"].rstrip("/")
    values["R4_CHAIN_ID"] = values["R4_CHAIN_ID"] or str(agent_kit.maroo.CHAIN_ID)
    missing = [k for k, value in values.items() if not value]
    if missing:
        raise ValueError("Missing checkout configuration: " + ", ".join(missing))
    if values["R4_SELLER_ADDRESS"].lower() != ctx["addresses"]["shop"].lower():
        raise ValueError("R4_SELLER_ADDRESS does not match the shop wallet")
    if not values["R4_CHAIN_ID"].isdigit() or int(values["R4_CHAIN_ID"]) <= 0:
        raise ValueError("Invalid R4_CHAIN_ID")
    os.environ.update(values)


def shop_app(root, name, mind, toolbox, public):
    app = kit_agent_app(root, name, mind, toolbox, public)
    if "shop" not in mind.roles:
        return app

    configure_checkout(toolbox.ctx)

    async def dispatch(req, call_next):
        path = req.url.path.lstrip("/")
        if path == ".well-known/acp.json" or path.startswith("acp/"):
            ctx = toolbox.ctx
            if not ctx.get("shop_url") or not ctx["tokens"].get("shop"):
                return JSONResponse({"error": "shop registration pending"}, status_code=503)
            remote = agent_kit.mk.Market(ctx["market"])
            remote.token["shop"] = ctx["tokens"]["shop"]
            try:
                acp = GrantCheckedAcpShop(ctx["signer"].keys["shop"], remote)
                return await acp.handle(req, path, await req.body(), ctx["shop_url"])
            finally:
                remote.c.close()
        if req.method == "POST" and req.url.path == "/":
            try:
                rpc = await req.json()
            except (ValueError, UnicodeError):
                return await call_next(req)
            if (isinstance(rpc, dict) and rpc.get("method") in ("SendMessage", "message/send", "GetTask", "tasks/get")
                    and isinstance(rpc.get("params"), dict)):
                message = rpc["params"].get("message")
                parts = message.get("parts") if isinstance(message, dict) else None
                commands = [p["data"] for p in parts if isinstance(p, dict) and isinstance(p.get("data"), dict)
                            and p["data"].get("protocol") in (PROTOCOL, QUOTE_PROTOCOL)] if isinstance(parts, list) else []
                if commands and rpc["method"] == "SendMessage":
                    if len(commands) != 1 or message.get("role") != "ROLE_USER":
                        return JSONResponse({"jsonrpc":"2.0", "id":rpc.get("id"),
                                             "error":{"code":-32602, "message":"Invalid checkout message"}})
                    try:
                        if commands[0]["protocol"] == QUOTE_PROTOCOL:
                            result = await asyncio.to_thread(quote_response, rpc, commands[0], toolbox.ctx)
                        else:
                            result = await asyncio.to_thread(checkout, rpc, commands[0], mind, toolbox.ctx)
                    except (psycopg.Error, subprocess.SubprocessError, httpx.HTTPError, OSError, KeyError, ValueError):
                        result = {"jsonrpc":"2.0", "id":rpc.get("id"),
                                  "error":{"code":-32003, "message":"Checkout service unavailable"}}
                    return JSONResponse(result)
                # Only the authenticated branch above can deliver a checkout. Conversation
                # handlers may return other structured data (for example a negotiation quote).
                plain_text = isinstance(parts, list) and all(isinstance(p, dict) and "text" in p for p in parts)
                response = await call_next(req)
                body = b"".join([chunk async for chunk in response.body_iterator])
                headers = dict(response.headers)
                headers.pop("content-length", None)
                if "application/json" in headers.get("content-type", ""):
                    reply = json.loads(body)
                    result = reply.get("result")
                    task = result.get("task", result) if isinstance(result, dict) else None
                    if isinstance(task, dict) and (plain_text or contains_checkout(task)):
                        task.pop("artifacts", None)
                        return JSONResponse(reply, status_code=response.status_code, headers=headers)
                return Response(body, status_code=response.status_code, headers=headers)
        return await call_next(req)

    attach_maintenance(app, toolbox.ctx)
    app.add_middleware(BaseHTTPMiddleware, dispatch=dispatch)
    return app


if __name__ == "__main__":
    from model_limits import ShopMind, ShopModel
    from quick_tunnel import open_tunnel
    agent_kit.Model = ShopModel
    agent_kit.Mind = ShopMind
    agent_kit.mk.open_tunnel = open_tunnel
    agent_kit.Signer = ShopSigner
    agent_kit.agent_app = shop_app
    agent_kit.main()
