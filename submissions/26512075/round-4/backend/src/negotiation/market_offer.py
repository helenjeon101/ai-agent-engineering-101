"""Build one-unit seller offers from the registered shop's official market inventory."""
import os
import time
from uuid import uuid4

import httpx
import psycopg
from psycopg.rows import dict_row

from negotiation import ADDRESS, MAX_PRICE, floor_total, identifier, integer, verified
from checkout_policy import validate_checkout
import market_kit as market

QUOTE_PROTOCOL = "r4-offer/1"


def authenticated_quote(command, message, ctx):
    action = command.get("action")
    if not isinstance(action, dict):
        return False
    ids = {k: message.get(k) for k in ("contextId", "taskId", "messageId")}
    buyer = action.get("buyer")
    if (not all(identifier(v) for v in ids.values()) or not identifier(action.get("item"))
            or not isinstance(buyer, str) or not ADDRESS.fullmatch(buyer)):
        return False
    expected = dict(protocol=QUOTE_PROTOCOL, intent="quote", buyer=buyer, item=action["item"],
                    seller=ctx["addresses"]["shop"].lower(), market=os.environ["R4_MARKET_ID"],
                    chain=int(os.environ["R4_CHAIN_ID"]), proofExpiresAt=action.get("proofExpiresAt"), **ids)
    now = int(time.time() * 1000)
    return (action == expected and type(action["chain"]) is int
            and integer(action["proofExpiresAt"], now + 1, now + 120_000)
            and verified(action, command.get("signature"), buyer))


def unit_terms(unit, sku, now):
    if (not isinstance(unit, dict) or unit.get("sku") != sku or not identifier(unit.get("unit"))
            or unit.get("grade") not in ("A", "B", "C") or "expires_at" not in unit
            or not all(integer(unit.get(k), 1, MAX_PRICE) for k in ("cost", "list_price"))):
        return False
    expiry = unit["expires_at"]
    return expiry is None or (type(expiry) in (int, float) and expiry >= now + 1)


def opening_price(unit):
    reference = unit["list_price"]
    floor = floor_total(unit["cost"], "agent")
    steps = max(0, (floor * 10_000 - reference * 12_000) // (reference * 50) + 1)
    return (reference * (12_000 + steps * 50) + 9_999) // 10_000


def inventory_units(ctx, sku, seller):
    url = ctx["market"].rstrip("/") + "/api/inventory"
    response = httpx.get(url, headers={"Authorization": "Bearer " + ctx["tokens"]["shop"]}, timeout=4)
    response.raise_for_status()
    stock = response.json()
    if (not isinstance(stock, dict) or stock.get("round") != 4 or
            market.maroo.normalize_address(stock.get("wallet")) != market.maroo.normalize_address(seller)
            or not isinstance(stock.get("units"), list)):
        raise ValueError("unexpected inventory identity")
    return {u["unit"]: u for u in stock["units"] if unit_terms(u, sku, time.time())}


def current_offer(ctx, action):
    seller = ctx["addresses"]["shop"].lower()
    if not ctx.get("shop_url") or seller != os.environ["R4_SELLER_ADDRESS"].lower():
        raise ValueError("unregistered seller")
    sku = action["item"]
    buyer, context, task = (action[k] for k in ("buyer", "contextId", "taskId"))
    with psycopg.connect(os.environ["R4_PG_DSN"], row_factory=dict_row) as db:
        # Serialize quote writers for this SKU. Checkout and release take the grant
        # lock before the SKU row, so preserve that order for an existing task.
        db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (sku,))
        previous = db.execute("""SELECT * FROM public.negotiation_grant
            WHERE buyer=%s AND context_id=%s AND task_id=%s FOR UPDATE""", (buyer, context, task)).fetchone()
        if previous and (previous["sku"] != sku or previous["revoked_at"] or previous["expires_at"] <= time.time()):
            return None
        units = inventory_units(ctx, sku, seller)
        if not units:
            db.execute("UPDATE public.inventory SET stock=0 WHERE sku=%s", (sku,))
            return None
        db.execute("""INSERT INTO public.inventory (sku,unit_cost,stock,ask_unit_price)
            VALUES (%s,%s,0,%s) ON CONFLICT DO NOTHING""",
            (sku, min(u["cost"] for u in units.values()), min(u["list_price"] for u in units.values())))
        db.execute("SELECT sku FROM public.inventory WHERE sku=%s FOR UPDATE", (sku,))
        allocated = db.execute("""SELECT inventory_unit FROM public.negotiation_checkout WHERE inventory_unit=ANY(%s)
            UNION ALL SELECT g.inventory_unit FROM public.negotiation_grant g
            WHERE g.sku=%s AND g.fingerprint IS NOT NULL AND NOT EXISTS
            (SELECT 1 FROM public.negotiation_checkout c WHERE c.trade_id=g.trade_id)""", (list(units), sku)).fetchall()
        unavailable = {row["inventory_unit"] for row in allocated}
        available = [u for key, u in units.items() if key not in unavailable]
        count = max(0, len(available) - sum(row["inventory_unit"] is None for row in allocated))
        if not count:
            db.execute("UPDATE public.inventory SET stock=0 WHERE sku=%s", (sku,))
            return None
        # Store the lowest available SKU terms. Each grant uses its own unit cost and price.
        cost = min(u["cost"] for u in available)
        ask = min(opening_price(u) for u in available)
        if not integer(ask, 1, MAX_PRICE):
            raise ValueError("price outside inventory bounds")
        db.execute("UPDATE public.inventory SET unit_cost=%s, ask_unit_price=%s, stock=%s WHERE sku=%s",
                   (cost, ask, count, sku))
        if previous:
            unit = units.get(previous["inventory_unit"])
            if (not unit or unit["unit"] in unavailable or previous["unit_price"] < opening_price(unit)
                    or previous["offer_unit_cost"] not in (None, unit["cost"])):
                return None
            price, expiry = previous["unit_price"], previous["expires_at"]
            version = previous["offer_version"] or previous["trade_id"]
        else:
            # Prefer a unit without an outstanding quote. Quotes themselves do not reserve stock.
            offered = db.execute("""SELECT DISTINCT inventory_unit FROM public.negotiation_grant
                WHERE sku=%s AND revoked_at IS NULL AND expires_at > extract(epoch FROM now())""", (sku,)).fetchall()
            pending = {r["inventory_unit"] for r in offered}
            unit = min(available, key=lambda u: (u["unit"] in pending, u["expires_at"] or float("inf"), u["unit"]))
            price = opening_price(unit)
            if not integer(price, 1, MAX_PRICE):
                return None
            version, expiry = uuid4().hex, int(min(time.time() + 120, unit["expires_at"] or float("inf")))
        validate_checkout(dict(unit=unit["unit"], item=sku, currency="credits", price=price), unit, "agent",
                          market.maroo.MARKET_FEE_BPS, market.maroo.NETWORK_FEE_CREDITS // 2)
        if expiry <= time.time() or action["proofExpiresAt"] <= time.time() * 1000 or not version:
            return None
        if not previous:
            inserted = db.execute("""INSERT INTO public.negotiation_grant
                (trade_id,buyer,context_id,task_id,sku,quantity,unit_price,expires_at,inventory_unit,offer_version,offer_unit_cost)
                VALUES (%s,%s,%s,%s,%s,1,%s,%s,%s,%s,%s)
                ON CONFLICT (buyer,context_id,task_id) DO NOTHING RETURNING trade_id""",
                (uuid4().hex,buyer,context,task,sku,price,expiry,unit["unit"],version,unit["cost"])).fetchone()
            if not inserted:
                return None
        return dict(taskId=task, item=sku, price=price, unit=unit["unit"], version=version, expiresAt=expiry*1000)


def quote_response(rpc, command, ctx):
    msg = rpc["params"]["message"]
    envelope = dict(jsonrpc="2.0", id=rpc.get("id"))
    if not authenticated_quote(command, msg, ctx):
        return {**envelope, "error": {"code": -32001, "message": "Signed buyer quote request required"}}
    offer = current_offer(ctx, command["action"])
    if not offer:
        return {**envelope, "error": {"code": -32004, "message": "No current offer available for this task and SKU"}}
    task = dict(id=msg["taskId"], contextId=msg["contextId"], status={"state": "TASK_STATE_INPUT_REQUIRED"},
                artifacts=[dict(artifactId=offer["version"], parts=[{"data": {"kind": "offer", "offer": offer}}])])
    return {**envelope, "result": {"task": task}}
