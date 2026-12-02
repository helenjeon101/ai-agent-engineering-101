from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
import asyncio
import base64
import hashlib
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import io
import os
import runpy
from pathlib import Path
import subprocess
import sys
import time
import unittest
from uuid import uuid4
from types import SimpleNamespace
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import httpx
import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "src" / "negotiation"))
from checkout_service import CheckoutService, Kit, market, shop_jwt_payload
from checkout_maintenance import maintenance_pass, expire_reservations
from shop_agent import PROTOCOL, ROOT, ShopSigner, shop_app
from acp_shop import BASE, GrantCheckedAcpShop, request_proof
from agent_kit import Signer
from negotiation import Negotiator, canonical
from storage import PostgresStore
sys.path.insert(0, str(ROOT / "scripts"))
import buyer_checkout


class NegotiationGrantTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.units = {}
        cls.ledger = []

        class Inventory(BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path.startswith("/api/ledger?after="):
                    after = int(self.path.split("=")[1])
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(json.dumps([r for r in cls.ledger if r["seq"] > after][:500]).encode())
                    return
                if self.path != "/api/inventory" or self.headers.get("Authorization") != "Bearer test-shop-token":
                    self.send_error(403)
                    return
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps({"round": 4, "wallet": cls.wallet.address, "units": list(cls.units.values())}).encode())

            def log_message(self, *args):
                pass

        api = ThreadingHTTPServer(("127.0.0.1", 0), Inventory)
        Thread(target=api.serve_forever, daemon=True).start()
        cls.addClassCleanup(api.server_close)
        cls.addClassCleanup(api.shutdown)
        cls.market_url = f"http://127.0.0.1:{api.server_port}"
        cls.wallet = market.maroo.Wallet.generate()
        os.environ["R4_SELLER_ADDRESS"] = cls.wallet.address
        cls.signer = Signer({"shop": cls.wallet}, None)
        cls.addClassCleanup(cls.signer.http.server_close)
        cls.addClassCleanup(cls.signer.http.shutdown)

    def setUp(self):
        self.key = uuid4().hex
        self.buyer_key = market.maroo.Wallet.generate()
        self.buyer = self.buyer_key.address.lower()
        self.expiry = int(time.time()) + 120
        self.offer = dict(taskId=self.key, item=self.key, unit=self.key, price=5000, version=self.key, expiresAt=self.expiry*1000)
        self.units[self.key] = dict(unit=self.key, sku=self.key, cost=1000, grade="A", expires_at=None, cert={}, supplied_at=1)
        self.kit_args = dict(market=self.market_url, tokens={"shop":"test-shop-token"}, name="test-shop", shop_url="http://test-shop.invalid", addresses={"shop": self.wallet.address},
                             signer=self.signer.url, cap=self.signer.grant("checkout", {"wallet": ["sign", "sign_jwt"],
                                                                                      "identity": ["shop"]}, 120))
        self.addCleanup(self.signer.revoke, self.kit_args["cap"])
        self.db = psycopg.connect(os.environ["R4_PG_DSN"], autocommit=True, row_factory=dict_row)
        self.addCleanup(self.db.close)
        self.db.execute("INSERT INTO inventory VALUES (%s, 1000, 1, 5000)", (self.key,))
        self.db.execute("""INSERT INTO negotiation_grant
            (trade_id,buyer,context_id,task_id,sku,quantity,unit_price,expires_at,inventory_unit)
            VALUES (%s,%s,%s,%s,%s,1,5000,%s,%s)""",
            (self.key, self.buyer, self.key, self.key, self.key, self.expiry, self.key))

    @contextmanager
    def service(self, context=None):
        with psycopg.connect(os.environ["R4_PG_DSN"], autocommit=True, row_factory=dict_row) as db:
            yield CheckoutService(db, context or self.key, Kit(self.kit_args, {}, False))

    def stock(self):
        return self.db.execute("SELECT stock FROM inventory WHERE sku=%s", (self.key,)).fetchone()["stock"]

    def test_duplicate_confirmations_and_revoke(self):
        def confirm(_):
            with self.service() as service:
                return service.issue(self.offer, self.buyer, "message", "jwt")
        with ThreadPoolExecutor(max_workers=10) as threads:
            replies = list(threads.map(confirm, range(20)))
        self.assertIn("checkout_jwt", replies[0])
        self.assertEqual(replies, [replies[0]] * 20)
        self.assertEqual(self.stock(), 0)
        with self.service() as service, self.service("other-context") as other:
            self.assertTrue(service.verify(replies[0], self.offer, self.buyer))
            self.assertFalse(other.verify(replies[0], self.offer, self.buyer))
            self.assertFalse(service.verify({"checkout_jwt": "invalid"}, self.offer, self.buyer))
            self.assertIsNone(service.issue(self.offer, self.buyer, "message", "receipt"))
            other.revoke(self.key, self.buyer, self.offer["version"])
            self.assertTrue(service.verify(replies[0], self.offer, self.buyer))
            service.revoke(self.key, self.buyer, self.offer["version"])
            self.assertFalse(service.verify(replies[0], self.offer, self.buyer))
            self.assertIsNone(service.issue(self.offer, self.buyer, "message", "jwt"))
        self.assertEqual(self.stock(), 0)

    def test_revised_offer_and_competing_grants_for_last_stock(self):
        revised = {**self.offer, "version": "revision-2"}
        self.db.execute("UPDATE negotiation_grant SET offer_version=%s WHERE trade_id=%s", (revised["version"], self.key))
        other = uuid4().hex
        self.db.execute("""INSERT INTO negotiation_grant
            (trade_id,buyer,context_id,task_id,sku,quantity,unit_price,expires_at,inventory_unit)
            VALUES (%s,%s,%s,%s,%s,1,5000,%s,%s)""", (other, self.buyer, other, other, self.key, self.expiry, other))
        with self.service() as service:
            self.assertIsNone(service.issue(self.offer, self.buyer, "m", "jwt"))
            service.revoke(self.key, self.buyer, self.offer["version"])
        self.units[other] = {**self.units[self.key], "unit": other}
        competing = {**self.offer, "version": other, "taskId": other, "unit": other}

        def issue(offer):
            with self.service(offer["taskId"]) as service:
                return service.issue(offer, self.buyer, "m", "jwt")

        with ThreadPoolExecutor(max_workers=2) as threads:
            replies = list(threads.map(issue, [revised, competing]))
        self.assertEqual(sum(result is not None for result in replies), 1)
        self.assertEqual(self.stock(), 0)

    def test_expiry_blocks_replay_and_released_reservation_is_not_reused(self):
        with self.service() as service:
            row = service.grant(self.offer, self.buyer)
            self.db.execute("UPDATE inventory SET stock=0 WHERE sku=%s", (self.key,))
            self.db.execute("UPDATE negotiation_grant SET fingerprint=%s WHERE trade_id=%s",
                            (service.fingerprint(row), self.key))
            service.revoke(self.key, self.buyer, self.offer["version"])
            service.revoke(self.key, self.buyer, self.offer["version"])
            self.assertEqual(self.stock(), 1)
            self.assertIsNone(self.db.execute("SELECT fingerprint FROM negotiation_grant WHERE trade_id=%s",
                                              (self.key,)).fetchone()["fingerprint"])
            expired = int(time.time()) - 1
            self.db.execute("UPDATE negotiation_grant SET revoked_at=NULL,expires_at=%s WHERE trade_id=%s",
                            (expired, self.key))
            self.assertIsNone(service.issue({**self.offer, "expiresAt": expired*1000}, self.buyer, "m", "jwt"))

    def test_market_unit_before_sign_and_replay(self):
        original = self.units.pop(self.key)
        with self.service() as service:
            self.assertIsNone(service.issue(self.offer, self.buyer, "m", "jwt"))
            for changes in ({"sku": "changed"}, {"grade": "expired"}, {"expires_at": time.time()-1}, {"cost": 8000}):
                self.units[self.key] = {**original, **changes}
                self.assertIsNone(service.issue(self.offer, self.buyer, "m", "jwt"))
            self.assertEqual(self.stock(), 1)
            self.units[self.key] = original
            self.assertIsNone(service.issue({**self.offer, "unit": "different"}, self.buyer, "m", "jwt"))
            jwt = service.issue(self.offer, self.buyer, "m", "jwt")
            self.assertIn("checkout_jwt", jwt)
            del self.units[self.key]
            self.assertIsNone(service.issue(self.offer, self.buyer, "m", "jwt"))
            self.assertEqual(self.stock(), 0)
            service.revoke(self.key, self.buyer, self.offer["version"])
            self.assertFalse(service.verify(jwt, self.offer, self.buyer))
            # Local revocation cannot erase the shop signature from a delivered JWT.
            payload = market.jwt_payload(jwt["checkout_jwt"], self.wallet.address)
            self.assertEqual((payload["task"], payload["unit"], payload["price"]), (self.key, self.key, 5000))

    def test_offer_inventory_and_signer_guards(self):
        with self.service() as service:
            for changes in ({"version":"older"}, {"price":4999}, {"item":"other"}, {"expiresAt":100}):
                self.assertIsNone(service.issue({**self.offer, **changes}, self.buyer, "m", "jwt"))
            self.assertIsNone(service.issue(self.offer, "unverified-name", "m", "jwt"))
            for cost, stock, ask in [(5500, 1, 5000), (1000, 0, 5000), (1000, 1, 6000)]:
                self.db.execute("UPDATE inventory SET unit_cost=%s,stock=%s,ask_unit_price=%s WHERE sku=%s",
                                (cost, stock, ask, self.key))
                self.assertIsNone(service.issue(self.offer, self.buyer, "m", "jwt"))
            self.db.execute("UPDATE inventory SET ask_unit_price=5000 WHERE sku=%s", (self.key,))
            self.signer.revoke(self.kit_args["cap"])
            with self.assertRaises(PermissionError):
                service.issue(self.offer, self.buyer, "m", "jwt")
            self.assertEqual(self.stock(), 1)
            self.assertIsNone(self.db.execute("SELECT * FROM negotiation_checkout WHERE trade_id=%s",(self.key,)).fetchone())

    def test_existing_buyer_signature_reservation_and_receipt(self):
        payload = dict(protocol="r4-negotiation/1", action="reserve", round=4, market=os.environ["R4_MARKET_ID"],
                       chain_id=int(os.environ["R4_CHAIN_ID"]), seller=self.wallet.address.lower(), buyer=self.buyer,
                       expires_at=self.expiry, trade_id=self.key, task_id=self.key, context_id=self.key,
                       sku=self.key, quantity=1, unit_price=5000)
        args = dict(task_id=self.key, context_id=self.key, data={**payload, "signature":
                    base64.b64encode(self.buyer_key.sign(canonical(payload))).decode()})
        with ConnectionPool(os.environ["R4_PG_DSN"], min_size=1, max_size=2) as pool, self.service() as service:
            negotiator = Negotiator(PostgresStore(pool), payload["market"], payload["chain_id"], payload["seller"])
            self.assertEqual(negotiator.handle(args)["reply"], "reserved")
            receipt = service.issue(self.offer, self.buyer, "m", "receipt")
            self.assertTrue(service.verify(receipt, self.offer, self.buyer))
            self.assertEqual(self.stock(), 0)
            terms = {k: receipt["receipt"][k] for k in market.RECEIPT_KEYS}
            session = dict(terms, id="cs_test", unit=self.key, currency="credits", shop_url=self.kit_args["shop_url"])
            token = {"checkout_jwt": market.jwt_sign(self.wallet, session)}
            self.assertFalse(service.verify(token, self.offer, self.buyer, "cs_test"))
            self.assertFalse(service.verify(token, self.offer, self.buyer, "different"))
            service.revoke(self.key, self.buyer, self.offer["version"])
            self.assertFalse(service.verify(receipt, self.offer, self.buyer))
            self.assertFalse(service.verify(token, self.offer, self.buyer, "cs_test"))
            self.assertEqual(negotiator.handle(args)["reply"], "revoked_authorization")

    def acp_fixture(self):
        with self.service() as service:
            receipt = service.issue(self.offer, self.buyer, "msg", "receipt")["receipt"]
        remote = Mock()
        inventory = dict(round=4, units=[{**self.units[self.key], "cert": {}, "supplied_at": 1}])
        remote.call.return_value = SimpleNamespace(status_code=200, json=lambda: inventory)
        return remote, dict(receipt=receipt, line_items=[dict(id=self.key, quantity=1)])

    def acp_request(self, shop, method, path, data=None, *, wallet=None, unsigned=False, expired=False):
        body = json.dumps(data).encode() if data is not None else b""
        key = wallet or self.buyer_key
        expires = int(time.time()) + (-1 if expired else 90)
        proof = request_proof(method, path, body, self.wallet.address, key.address.lower(), expires)
        headers = {} if unsigned else {"x-r4-buyer": key.address.lower(), "x-r4-expires": str(expires),
                   "x-r4-signature": base64.b64encode(key.sign(canonical(proof))).decode()}
        req = SimpleNamespace(method=method, headers=headers)
        return shop.handle(req, path, body, self.kit_args["shop_url"])

    def test_acp_owner_concurrency_restart_and_cancel(self):
        remote, form = self.acp_fixture()
        def proxy():
            return GrantCheckedAcpShop(self.wallet, remote)
        async def exercise():
            other = market.maroo.Wallet.generate()
            for options in ({"unsigned": True}, {"expired": True}, {"wallet": other}):
                denied = await self.acp_request(proxy(), "POST", BASE, form, **options)
                self.assertIn(denied.status_code, (401, 409))
            remote.call.assert_not_called()
            replies = await asyncio.gather(*(self.acp_request(proxy(), "POST", BASE, form) for _ in range(20)))
            self.assertEqual(sorted(r.status_code for r in replies), [200]*19 + [201])
            sessions = [json.loads(r.body) for r in replies]
            self.assertEqual(sessions, [sessions[0]]*20)
            remote.call.assert_called_once()
            session = sessions[0]
            path = BASE + "/" + session["id"]
            token = {"checkout_jwt": session["checkout_jwt"]}
            with self.service() as service:
                self.assertTrue(service.verify(token, self.offer, self.buyer, session["id"]))
                self.assertFalse(service.verify(token, self.offer, self.buyer, "other"))
                self.assertFalse(service.verify(token, self.offer, other.address.lower(), session["id"]))
            for method, target in (("GET", path), ("POST", path+"/cancel"), ("POST", path+"/complete")):
                self.assertEqual((await self.acp_request(proxy(), method, target, unsigned=True)).status_code, 401)
                self.assertEqual((await self.acp_request(proxy(), method, target, wallet=other)).status_code, 409)
            self.assertEqual(json.loads((await self.acp_request(proxy(), "GET", path)).body), session)
            for _ in range(2):
                canceled = await self.acp_request(proxy(), "POST", path+"/cancel")
                self.assertEqual(canceled.status_code, 200)
                self.assertNotIn("checkout_jwt", json.loads(canceled.body))
            self.assertEqual(json.loads((await self.acp_request(proxy(), "GET", path)).body)["status"], "canceled")
            with self.service() as service:
                self.assertFalse(service.verify(token, self.offer, self.buyer, session["id"]))
            self.assertEqual((await self.acp_request(proxy(), "POST", path+"/complete")).status_code, 409)
            self.assertEqual((await self.acp_request(proxy(), "POST", BASE, form)).status_code, 409)
        asyncio.run(exercise())

    def test_acp_served_by_shop_launcher(self):
        _, form = self.acp_fixture()
        ctx = {**self.kit_args, "signer": self.signer}
        app = shop_app(ROOT, ctx["name"], SimpleNamespace(roles=["shop"]),
                       SimpleNamespace(ctx=ctx, handler=lambda _: None), [ctx["shop_url"]])
        async def exercise():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=ctx["shop_url"]) as client:
                self.assertEqual((await client.get("/.well-known/acp.json")).json()["authentication"]["protocol"], "r4-acp/1")
                path, body = "/" + BASE, canonical(form)
                expires = int(time.time()) + 60
                proof = request_proof("POST", BASE, body, self.wallet.address, self.buyer, expires)
                headers = {"X-R4-Buyer": self.buyer, "X-R4-Expires": str(expires),
                           "X-R4-Signature": base64.b64encode(self.buyer_key.sign(canonical(proof))).decode()}
                self.assertEqual((await client.post(path, content=body)).status_code, 401)
                self.assertEqual((await client.post(path, headers=headers, content=body+b" ")).status_code, 401)
                created = await client.post(path, headers=headers, content=body)
                self.assertEqual(created.status_code, 201)
                self.assertEqual(created.json()["unit"], self.key)
        asyncio.run(exercise())

    def test_acp_schema_upgrade_preserves_existing_checkouts(self):
        schema = (ROOT / "backend/db/schema.sql").read_text()
        # A dedicated schema in the disposable test DB simulates upgrading an older checkout table.
        namespace = "upgrade_" + self.key
        ddl = schema.replace("public.", namespace + ".")
        self.db.execute("CREATE SCHEMA " + namespace)
        self.db.execute(ddl)
        table = namespace + ".negotiation_checkout"
        self.db.execute("ALTER TABLE " + table + " DROP COLUMN acp_session")
        self.db.execute(f"INSERT INTO {namespace}.inventory VALUES ('a',1,2,2)")
        for trade in ("old", "new"):
            self.db.execute(f"""INSERT INTO {namespace}.negotiation_grant
                (trade_id,buyer,context_id,task_id,sku,quantity,unit_price,expires_at)
                VALUES (%s,'buyer','ctx',%s,'a',1,2,100)""", (trade, trade))
        def insert(trade):
            self.db.execute(f"""INSERT INTO {table}
                (trade_id,buyer,context_id,task_id,message_id,inventory_unit,offer_version,expires_at,route,artifact)
                VALUES (%s,'buyer','ctx',%s,'msg',%s,'1',100,'receipt',to_jsonb(%s::text))""", (trade,)*4)
        insert("old")
        self.db.execute(ddl)
        insert("new")
        self.db.execute(ddl)
        rows = self.db.execute(f"SELECT trade_id,acp_session FROM {table} ORDER BY trade_id").fetchall()
        self.assertEqual(rows, [dict(trade_id="new", acp_session=None),
                                dict(trade_id="old", acp_session={"status": "legacy_unverified"})])

    def acp_payment(self, session):
        order = "order-" + self.key
        def signed(mandate):
            return dict(mandate=mandate, sig=base64.b64encode(self.buyer_key.sign(canonical(mandate))).decode())
        return {"payment_data": dict(order=order, checkout_mandate=signed(dict(order=order, checkout_jwt=session["checkout_jwt"])),
                                     payment_mandate=signed(dict(order=order)))}

    def test_acp_complete_and_uncertain_market_response(self):
        remote, form = self.acp_fixture()
        shop = GrantCheckedAcpShop(self.wallet, remote)
        session = json.loads(asyncio.run(self.acp_request(shop, "POST", BASE, form)).body)
        path = BASE + "/" + session["id"]
        def complete(data):
            return asyncio.run(self.acp_request(shop, "POST", path+"/complete", data))
        remote.call.reset_mock()
        self.assertEqual(complete({}).status_code, 403)
        remote.call.assert_not_called()
        pay = self.acp_payment(session)
        remote.call.return_value = SimpleNamespace(status_code=400)
        self.assertEqual(complete(pay).status_code, 402)
        remote.call.side_effect = httpx.ReadTimeout("market reply unavailable")
        self.assertEqual(complete(pay).status_code, 503)
        self.assertEqual(complete(pay).status_code, 409)
        self.assertEqual(remote.call.call_count, 2)
        restored = GrantCheckedAcpShop(self.wallet, remote)
        state = json.loads(asyncio.run(self.acp_request(restored, "GET", path)).body)
        self.assertEqual((state["status"], state["settlement_order"]), ("settling", pay["payment_data"]["order"]))
        self.assertNotIn("checkout_jwt", state)

    def test_acp_completed_session_and_grant_revocation(self):
        remote, form = self.acp_fixture()
        shop = GrantCheckedAcpShop(self.wallet, remote)
        session = json.loads(asyncio.run(self.acp_request(shop, "POST", BASE, form)).body)
        path = BASE + "/" + session["id"]
        pay = self.acp_payment(session)
        remote.call.reset_mock()
        remote.call.return_value = SimpleNamespace(status_code=200, json=lambda: {"mandate_receipt": {"unit": self.key}})
        for _ in range(2):
            response = asyncio.run(self.acp_request(shop, "POST", path+"/complete", pay))
            self.assertEqual(json.loads(response.body)["status"], "completed")
        remote.call.assert_called_once()
        with self.service() as service:
            token = {"checkout_jwt": session["checkout_jwt"]}
            self.assertFalse(service.verify(token, self.offer, self.buyer, session["id"]))
            service.revoke(self.key, self.buyer, self.offer["version"])
        for method, target, data in (("POST", BASE, form), ("GET", path, None), ("POST", path+"/complete", pay)):
            self.assertEqual(asyncio.run(self.acp_request(shop, method, target, data)).status_code, 409)

    def test_direct_jwt_unit_expiry_and_legacy_inventory(self):
        from unittest.mock import patch
        unit_expiry = self.expiry - 30
        self.units[self.key]["expires_at"] = unit_expiry
        with self.service() as service:
            token = service.issue(self.offer, self.buyer, "m", "jwt")
            payload = market.jwt_payload(token["checkout_jwt"], self.wallet.address)
            self.assertEqual(payload["exp"], unit_expiry)
            with patch("checkout_service.time.time", return_value=unit_expiry):
                self.assertFalse(service.verify(token, self.offer, self.buyer))
                self.assertIsNone(service.issue(self.offer, self.buyer, "m", "jwt"))
            # A token from before expiry capping also needs a current inventory unit.
            from psycopg.types.json import Jsonb
            legacy = {"checkout_jwt": market.jwt_sign(self.wallet, dict(payload, exp=self.expiry))}
            self.db.execute("UPDATE negotiation_checkout SET artifact=%s WHERE trade_id=%s", (Jsonb(legacy), self.key))
            self.units[self.key]["expires_at"] = time.time() - 1
            self.assertFalse(service.verify(legacy, self.offer, self.buyer))

    def test_market_settlement_consumes_only_matching_jwt(self):
        with self.service() as service:
            token = service.issue(self.offer, self.buyer, "m", "jwt")
            self.assertTrue(service.verify(token, self.offer, self.buyer))
            digest = market.b64url(hashlib.sha256(token["checkout_jwt"].encode()).digest())
            entry = dict(order=self.key, shop=self.kit_args["shop_url"], amount=5000, item=self.key,
                         unit=self.key, checkout_hash=digest)
            for wrong in ({"checkout_hash": "different"}, {"amount": 4999}, {"shop": "different"}):
                self.ledger.append(dict(seq=len(self.ledger)+1, kind="settle", data={**entry, **wrong}))
            maintenance_pass(self.kit_args)
            self.assertTrue(service.verify(token, self.offer, self.buyer))
            self.ledger.append(dict(seq=len(self.ledger)+1, kind="settle", data=entry))
            maintenance_pass(self.kit_args)
            maintenance_pass(self.kit_args)
            self.assertFalse(service.verify(token, self.offer, self.buyer))
            self.assertIsNone(service.issue(self.offer, self.buyer, "m", "jwt"))
            row = self.db.execute("SELECT direct_settled_seq,direct_settled_order FROM negotiation_checkout WHERE trade_id=%s",
                                  (self.key,)).fetchone()
            self.assertEqual(row, dict(direct_settled_seq=len(self.ledger), direct_settled_order=self.key))
            self.assertEqual(self.stock(), 0)

    def test_expired_unissued_stock_released_once(self):
        self.db.execute("UPDATE inventory SET stock=0 WHERE sku=%s", (self.key,))
        self.db.execute("UPDATE negotiation_grant SET expires_at=0,fingerprint='reserved' WHERE trade_id=%s", (self.key,))
        def sweep(_):
            with psycopg.connect(os.environ["R4_PG_DSN"], autocommit=True) as conn:
                return expire_reservations(conn)
        with ThreadPoolExecutor(max_workers=4) as threads:
            counts = list(threads.map(sweep, range(8)))
        self.assertEqual(sum(counts), 1)
        self.assertEqual(self.stock(), 1)
        self.assertEqual(sweep(None), 0)
        with self.service() as service:
            self.assertIsNone(service.issue(self.offer, self.buyer, "m", "jwt"))

    def test_shop_lifespan_expires_only_unissued_reservations(self):
        self.db.execute("UPDATE inventory SET stock=2 WHERE sku=%s", (self.key,))
        with self.service() as service:
            self.assertIn("checkout_jwt", service.issue(self.offer, self.buyer, "m", "jwt"))
        self.db.execute("UPDATE negotiation_grant SET expires_at=0 WHERE trade_id=%s", (self.key,))
        self.db.execute("UPDATE inventory SET stock=stock-1 WHERE sku=%s", (self.key,))
        pending = self.key + "-pending"
        self.db.execute("""INSERT INTO negotiation_grant
            (trade_id,buyer,context_id,task_id,sku,quantity,unit_price,expires_at,fingerprint)
            VALUES (%s,%s,%s,%s,%s,1,5000,0,'reserved')""", (pending, self.buyer, pending, pending, self.key))
        ctx = {**self.kit_args, "signer": self.signer}
        app = shop_app(ROOT, ctx["name"], SimpleNamespace(roles=["shop"]),
                       SimpleNamespace(ctx=ctx, handler=lambda _: None), [ctx["shop_url"]])
        async def exercise():
            async with app.router.lifespan_context(app):
                for _ in range(100):
                    if self.stock() == 1:
                        return
                    await asyncio.sleep(0.05)
                self.fail("shop startup did not release the pending reservation")
        asyncio.run(exercise())
        issued = self.db.execute("SELECT revoked_at,fingerprint FROM negotiation_grant WHERE trade_id=%s",
                                 (self.key,)).fetchone()
        self.assertIsNone(issued["revoked_at"])
        self.assertIsNotNone(issued["fingerprint"])
        self.assertEqual(self.stock(), 1)

    def test_checkout_jwt_verifier(self):
        for payload in ({"price": True}, {"price": 10, "exp": self.expiry - 200}):
            self.assertIsNone(shop_jwt_payload(market.jwt_sign(self.wallet, payload), self.wallet.address))
        token = market.jwt_sign(self.wallet, {"price": 10, "exp": self.expiry})
        self.assertEqual(shop_jwt_payload(token, self.wallet.address)["price"], 10)
        self.assertIsNone(shop_jwt_payload(token, self.buyer))
        self.assertIsNone(shop_jwt_payload("unexpected." + token.split(".", 1)[1], self.wallet.address))

    def seller_endpoint(self, public_url=None):
        signer = ShopSigner({"shop": self.wallet}, None)
        self.addCleanup(signer.http.server_close)
        self.addCleanup(signer.http.shutdown)
        events = []
        def deliver(event):
            events.append(event)
            # An untrusted fallback result must never become the customer's checkout.
            event.answer = {"reply": "상품을 확인했습니다.", "data": {"receipt": {"item": "sample"}}}
            if event.frm.startswith("authenticated buyer"):
                event.answer["data"] = {"intent": "confirm"}
            event.done.set()
            return event

        ctx = {**self.kit_args, "signer": signer}
        if public_url:
            ctx["shop_url"] = public_url
        app = shop_app(ROOT, ctx["name"], SimpleNamespace(roles=["shop"], deliver=deliver),
                       SimpleNamespace(ctx=ctx, handler=lambda _: None), [ctx["shop_url"]])
        return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://shop"), signer, events

    def signed(self, intent, mid, offer, wallet, *, route="jwt", buyer=None, proof_ttl=60000):
        task = offer["taskId"]
        action = dict(protocol=PROTOCOL, market=os.environ["R4_MARKET_ID"], chain=int(os.environ["R4_CHAIN_ID"]),
                      buyer=buyer or self.buyer, seller=self.wallet.address.lower(), intent=intent, route=route,
                      offer=offer, taskId=task, contextId=task, messageId=mid)
        if route == "jwt" and intent == "confirm" and proof_ttl is not None:
            action.update(nonce=uuid4().hex, proofExpiresAt=int(time.time()*1000) + proof_ttl)
        signature = base64.b64encode(wallet.sign(canonical(action))).decode()
        return dict(role="ROLE_USER", messageId=mid, taskId=task, contextId=task,
                    parts=[{"data": dict(protocol=PROTOCOL, action=action, signature=signature)}])

    async def send(self, client, message):
        res = await client.post("/", headers={"A2A-Version": "1.0"}, json={
            "jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {"message": message}})
        res.raise_for_status()
        return res.json()

    @staticmethod
    def artifacts(response):
        result = response["result"]
        return [p["data"] for a in result.get("task", result).get("artifacts", []) for p in a["parts"]]

    def test_market_offer_to_external_buyer_checkout_and_ledger(self):
        sku = "market-" + self.key
        unit = "unit-" + self.key
        self.units[unit] = dict(sku=sku, unit=unit, cost=1000, list_price=2000, grade="A", expires_at=None)
        self.addCleanup(self.units.pop, unit)
        registry = dict(buyer=self.buyer, seller=self.wallet.address.lower(), market=os.environ["R4_MARKET_ID"],
                        chain=int(os.environ["R4_CHAIN_ID"]))
        def message(**kwargs):
            return buyer_checkout.make_message(lambda a: base64.b64encode(self.buyer_key.sign(canonical(a))).decode(),
                self.buyer, registry["seller"], registry["market"], registry["chain"], sku, **kwargs)

        async def purchase():
            client, _, _ = self.seller_endpoint()
            async with client:
                inquiry = message()
                unsigned = {**inquiry, "parts": [{"data": {**inquiry["parts"][0]["data"], "signature": ""}}]}
                self.assertEqual((await self.send(client, unsigned))["error"]["code"], -32001)
                reply = await self.send(client, inquiry)
                offer = self.artifacts(reply)[0]["offer"]
                self.assertEqual((offer["item"], offer["unit"], offer["price"]), (sku, unit, 2400))
                self.assertEqual(self.artifacts(await self.send(client, inquiry))[0]["offer"], offer)
                quote = dict(**registry, contextId=inquiry["contextId"], offer=offer)
                with self.assertRaises(ValueError):
                    message(quote=quote, max_price=2399)
                token = self.artifacts(await self.send(client, message(quote=quote, max_price=2400)))[0]["checkout_jwt"]
                self.assertEqual(self.artifacts(await self.send(client, message(quote=quote, max_price=2400)))[0]["checkout_jwt"], token)
                self.assertIn("error", await self.send(client, message()))
                return token

        token = asyncio.run(purchase())
        self.assertEqual(self.db.execute("SELECT stock,unit_cost FROM inventory WHERE sku=%s", (sku,)).fetchone(),
                         dict(stock=0,unit_cost=1000))
        digest = market.b64url(hashlib.sha256(token.encode()).digest())
        order = "order-" + self.key
        self.ledger.append(dict(seq=len(self.ledger)+1, kind="settle", data=dict(order=order, shop=self.kit_args["shop_url"],
                                amount=2400, item=sku, unit=unit, checkout_hash=digest)))
        maintenance_pass(self.kit_args)
        self.assertEqual(self.db.execute("SELECT direct_settled_order FROM negotiation_checkout WHERE inventory_unit=%s",
                                         (unit,)).fetchone()["direct_settled_order"], order)

    def test_buyer_cli_uses_registered_shop_and_validates_checkout(self):
        sku = "cli-" + self.key
        unit = "cli-unit-" + self.key
        self.units[unit] = dict(sku=sku, unit=unit, cost=1000, list_price=2000, grade="A", expires_at=None)
        self.addCleanup(self.units.pop, unit)
        seller_url = "https://shop.example"
        client, _, _ = self.seller_endpoint(seller_url)
        self.addCleanup(lambda: asyncio.run(client.aclose()))

        def transport(request):
            if str(request.url) == "https://market.example/api/shops":
                return httpx.Response(200, json={"shops": [{"pubkey": self.wallet.address, "url": seller_url}]})
            self.assertEqual(str(request.url), seller_url + "/")
            rpc = json.loads(request.content)
            return httpx.Response(200, json=asyncio.run(client.post("/", json=rpc)).json())

        with TemporaryDirectory() as directory:
            keyfile = Path(directory) / "buyer_wallet.key"
            keyfile.write_text(self.buyer_key.key_hex())
            args = SimpleNamespace(seller=self.wallet.address, market_id=os.environ["R4_MARKET_ID"], wallet=keyfile,
                                   chain=int(os.environ["R4_CHAIN_ID"]), item=sku, command="quote",
                                   max_price=None, market_url="https://market.example")
            net = SimpleNamespace(Client=lambda **kw: httpx.Client(transport=httpx.MockTransport(transport), **kw))
            with patch.object(buyer_checkout, "httpx", net):
                quote = buyer_checkout.run(args)
                args.command, args.max_price = "confirm", 2400
                with patch.object(sys, "stdin", io.StringIO(json.dumps(quote))):
                    jwt = buyer_checkout.run(args)["checkout_jwt"]
                self.assertEqual(shop_jwt_payload(jwt, self.wallet.address)["unit"], unit)

    def test_seller_endpoint_authorization(self):
        client, signer, events = self.seller_endpoint()
        tool_cap = signer.grant("tool", {"wallet": ["sign", "sign_jwt"], "identity": ["shop"]}, 30)
        for operation in (dict(op="sign_jwt", payload={}), dict(op="sign", obj=dict.fromkeys(market.RECEIPT_KEYS))):
            with self.assertRaises(PermissionError):
                signer.do(dict(operation, role="shop", cap=tool_cap))

        async def replay():
            async with client:
                anonymous = await self.send(client, dict(role="ROLE_USER", messageId="q", metadata={"from": self.buyer},
                                            parts=[{"text": "구매할게요"}]))
                self.assertEqual(self.artifacts(anonymous), [])
                self.assertIn("error", await self.send(client, self.signed("confirm", "m", self.offer, self.wallet)))
                confirmation = self.signed("confirm", "m", self.offer, self.buyer_key)
                self.assertIn("error", await self.send(client, {**confirmation, "messageId": "different"}))
                self.assertEqual(self.stock(), 1)
                first = self.artifacts(await self.send(client, confirmation))
                self.assertIn("checkout_jwt", first[0])
                self.assertIn("error", await self.send(client, confirmation))
                for ttl in (None, -1, 300000):
                    self.assertIn("error", await self.send(client, self.signed("confirm", "m", self.offer, self.buyer_key, proof_ttl=ttl)))
                self.assertEqual(self.artifacts(await self.send(client, self.signed("confirm", "m", self.offer, self.buyer_key))), first)
                self.assertEqual(len(events), 2)
                self.assertEqual(self.stock(), 0)
                old = self.signed("cancel", "old", {**self.offer, "version": "old"}, self.buyer_key)
                self.assertEqual(self.artifacts(await self.send(client, old)), [])
                with self.service() as service:
                    self.assertTrue(service.verify(first[0], self.offer, self.buyer))
                cancel = self.signed("cancel", "cancel", self.offer, self.buyer_key)
                for _ in range(2):
                    self.assertEqual(self.artifacts(await self.send(client, cancel)), [{"kind": "no_checkout"}])
                with self.service() as service:
                    self.assertFalse(service.verify(first[0], self.offer, self.buyer))
                self.assertEqual(self.artifacts(await self.send(client, confirmation)), [{"kind": "no_checkout"}])
        asyncio.run(replay())

    async def checkout_conversation(self, route, closing_intent):
        client, signer, _ = self.seller_endpoint()
        async with client:
            def command(intent, mid, offer=None):
                return self.signed(intent, mid, offer or self.offer, self.buyer_key, route=route)
            stale = await self.send(client, command("confirm", "old", {**self.offer, "version": "old"}))
            self.assertEqual(self.artifacts(stale), [{"kind": "no_checkout"}])
            denied = await self.send(client, self.signed("confirm", "bad", self.offer, self.wallet, route=route))
            self.assertIn("error", denied)
            with patch.object(signer, "do", wraps=signer.do) as sign:
                confirmations = await asyncio.gather(*(self.send(client, command("confirm", "purchase")) for _ in range(2)))
            self.assertEqual(sign.call_count, 1)
            first = confirmations[0]
            artifact, = self.artifacts(first)
            self.assertEqual(self.artifacts(confirmations[1]), [artifact])
            with self.service() as service:
                self.assertTrue(service.verify(artifact, self.offer, self.buyer))
            self.assertEqual(self.stock(), 0)
            replies = [first]
            for part in ({"text": "가격을 알려 주세요"}, {"text": "할인되나요?"}, {"data": {"intent": "bargain"}}):
                message = dict(role="ROLE_USER", messageId=uuid4().hex, parts=[part], metadata={"from": self.buyer})
                answer = await self.send(client, message)
                self.assertEqual(self.artifacts(answer), [])
                replies.append(answer)
            closed = await self.send(client, command(closing_intent, "close"))
            self.assertEqual(self.artifacts(closed), [{"kind": "no_checkout"}])
            with self.service() as service:
                self.assertFalse(service.verify(artifact, self.offer, self.buyer))
            self.assertEqual(self.artifacts(await self.send(client, command("confirm", "purchase"))), [{"kind": "no_checkout"}])
            return replies + [closed]

    def test_signed_receipt_and_product_change(self):
        replies = asyncio.run(self.checkout_conversation("receipt", "change_item"))
        self.assertIn("sig_seller", self.artifacts(replies[0])[0]["receipt"])

    def test_signed_jwt_and_cancellation(self):
        replies = asyncio.run(self.checkout_conversation("jwt", "cancel"))
        self.assertIn("checkout_jwt", self.artifacts(replies[0])[0])

    def test_two_buyers_confirm_last_unit_via_send_message(self):
        other = market.maroo.Wallet.generate()
        task = uuid4().hex
        offer = {**self.offer, "taskId": task, "version": task}
        self.db.execute("""INSERT INTO negotiation_grant
            (trade_id,buyer,context_id,task_id,sku,quantity,unit_price,expires_at,inventory_unit)
            VALUES (%s,%s,%s,%s,%s,1,5000,%s,%s)""",
            (task, other.address.lower(), task, task, self.key, self.expiry, self.key))
        client, signer, _ = self.seller_endpoint()
        async def compete():
            async with client:
                return await asyncio.gather(
                    self.send(client, self.signed("confirm", "first", self.offer, self.buyer_key)),
                    self.send(client, self.signed("confirm", "second", offer, other, buyer=other.address.lower())))
        with patch.object(signer, "do", wraps=signer.do) as sign:
            results = asyncio.run(compete())
        self.assertEqual(sign.call_count, 1)
        outcomes = [self.artifacts(result) for result in results]
        self.assertEqual(sum(len(a) == 1 and "checkout_jwt" in a[0] for a in outcomes), 1)
        self.assertIn([{"kind": "no_checkout"}], outcomes)
        self.assertEqual(self.stock(), 0)
        self.assertEqual(self.db.execute("SELECT count(*) AS n FROM negotiation_checkout WHERE inventory_unit=%s",
                                         (self.key,)).fetchone()["n"], 1)

    def check_official_customer_cache(self, route, intent):
        source = Path(os.environ["R4_CUSTOMER_PY"])
        self.assertEqual(hashlib.sha256(source.read_bytes()).hexdigest(),
                         "d67382842d034b17364521de0f8057ab4db2f82aa962568499a06738e3c196ad")
        with patch.dict(sys.modules, {k: Mock() for k in ("persona_mind", "persona_world", "react")}), patch.object(sys, "path", sys.path.copy()):
            visit_class = runpy.run_path(str(source))["Visit"]
        responses = asyncio.run(self.checkout_conversation(route, intent))
        agent = "test-shop"
        visit = object.__new__(visit_class)
        visit.me, visit.tasks, visit.done = {"name": "customer", "token": "test"}, {}, {"heard": 0}
        visit.base, visit.mind = "http://market.invalid", Mock()
        visit.card, visit.beside = lambda _: {"url": "http://shop.invalid"}, lambda _: []
        visit.c = Mock()
        visit.c.post.side_effect = [httpx.Response(200, json=reply) for reply in responses]
        visit.c.get.return_value = httpx.Response(200, json={"shops": [{"name": agent}]})
        visit.settle = Mock(side_effect=AssertionError("obsolete checkout reached settlement"))
        with TemporaryDirectory() as directory:
            visit.d = Path(directory)
            for index, reply in enumerate(responses):
                visit.talk({"agent": agent, "text": "대화"})
                expected = responses[0] if index < len(responses)-1 else reply
                self.assertEqual(visit.last_data, (agent, self.artifacts(expected)))
            self.assertIn("buy needs", visit.buy({"agent": agent}))
            visit.c.get.assert_called_once()
            visit.settle.assert_not_called()

    @unittest.skipUnless(os.getenv("R4_CUSTOMER_PY"), "set R4_CUSTOMER_PY to the pinned official customer.py")
    def test_official_cached_jwt_after_cancel(self):
        self.check_official_customer_cache("jwt", "cancel")

    @unittest.skipUnless(os.getenv("R4_CUSTOMER_PY"), "set R4_CUSTOMER_PY to the pinned official customer.py")
    def test_official_cached_receipt_after_change(self):
        self.check_official_customer_cache("receipt", "change_item")

    def test_send_message_and_ledger_boundaries(self):
        subprocess.run(["node", "test/recovery/negotiation-ledger.mjs"], check=True, text=True,
            input=json.dumps(dict(offer=self.offer, buyer=self.buyer, kit=self.kit_args)))


if __name__ == "__main__":
    unittest.main()
