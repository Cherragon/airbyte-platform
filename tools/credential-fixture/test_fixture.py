"""Run with: python3 -m unittest discover -s tools/credential-fixture"""

import hashlib
import json
import secrets
import threading
import time
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from http.client import HTTPConnection
from pathlib import Path
from urllib.parse import urlencode

from fixture import serve

BINDINGS = json.loads((Path(__file__).parent / "bindings.example.json").read_text())
POSTGRES, GMAIL, API_KEY, STRUCTURED = (binding["binding_id"] for binding in BINDINGS)
SCOPE = {name: BINDINGS[0][name] for name in ("tenant_id", "workspace_id")}


class FixtureTest(unittest.TestCase):
    def setUp(self):
        self.server, self.authority = serve(json.loads(json.dumps(BINDINGS)))
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

    def call(self, method, path, body=None, headers=None):
        connection = HTTPConnection("127.0.0.1", self.server.server_address[1], timeout=5)
        connection.request(method, path, body, headers or {})
        response = connection.getresponse()
        result = response.status, json.loads(response.read()), response.headers
        connection.close()
        return result

    def control(self, operation, body, token="fixture-control"):
        return self.call("POST", f"/control/v1/{operation}", json.dumps(body), {"Authorization": f"Bearer {token}"})

    def open(self, binding, seconds=60, **changes):
        secret = secrets.token_urlsafe(32)
        body = {
            **SCOPE,
            "binding_id": binding,
            "attempt_id": str(uuid.uuid4()),
            "operation_id": str(uuid.uuid4()),
            "operation": "read",
            "authentication_digest": hashlib.sha256(secret.encode()).hexdigest(),
            "expires_at": (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat(),
            **changes,
        }
        status, _, _ = self.control("attempts/open", body)
        self.assertEqual(status, 200)
        return {**SCOPE, "client_id": body["attempt_id"], "client_secret": secret}

    def token(self, attempt, **extra):
        form = urlencode({**attempt, "grant_type": "client_credentials", **extra})
        return self.call("POST", "/v1/credentials/token", form, {"Content-Type": "application/x-www-form-urlencoded"})

    def resolve(self, attempt):
        return self.call("POST", "/v1/credentials/resolve", json.dumps(attempt), {"Content-Type": "application/json"})

    def test_settlement_before_open_is_terminal_and_scope_bound(self):
        attempt_id = str(uuid.uuid4())
        body = {
            **SCOPE,
            "binding_id": GMAIL,
            "attempt_id": attempt_id,
            "operation_id": str(uuid.uuid4()),
            "operation": "read",
            "authentication_digest": hashlib.sha256(secrets.token_urlsafe(32).encode()).hexdigest(),
            "expires_at": (datetime.now(timezone.utc) + timedelta(seconds=60)).isoformat(),
        }
        end = {**SCOPE, "attempt_id": attempt_id, "status": "canceled"}
        self.assertEqual(self.control("attempts/settle", end)[0], 200)
        self.assertEqual(self.control("attempts/open", body)[0], 409)
        self.assertEqual(self.control("attempts/settle", {**end, "status": "settled"})[1]["status"], "canceled")
        self.assertEqual(self.control("attempts/settle", {**end, "workspace_id": str(uuid.uuid4())})[0], 404)

    def test_resolves_each_material_kind(self):
        for index in (0, 2, 3):
            status, body, headers = self.resolve(self.open(BINDINGS[index]["binding_id"]))
            self.assertEqual((status, body), (200, {"kind": BINDINGS[index]["kind"], "value": BINDINGS[index]["value"]}))
            self.assertEqual(headers["Cache-Control"], "no-store")

    def test_tokens_expire_and_renew(self):
        self.authority.bindings[GMAIL]["token_ttl_seconds"] = 1
        attempt = self.open(GMAIL)
        first = self.token(attempt)[1]
        profile = "/gmail/v1/users/me/profile"
        self.assertEqual(self.call("GET", profile, headers={"Authorization": f"Bearer {first['access_token']}"})[0], 200)
        time.sleep(1.1)
        self.assertEqual(self.call("GET", profile, headers={"Authorization": f"Bearer {first['access_token']}"})[0], 401)
        second = self.token(attempt)[1]
        self.assertNotEqual(first["access_token"], second["access_token"])
        self.assertEqual(self.call("GET", profile, headers={"Authorization": f"Bearer {second['access_token']}"})[0], 200)

    def test_mail_can_be_listed_by_date(self):
        headers = {"Authorization": f"Bearer {self.token(self.open(GMAIL))[1]['access_token']}"}

        def listed(query):
            _, body, _ = self.call("GET", f"/gmail/v1/users/me/messages?{urlencode({'q': query})}", headers=headers)
            return [message["id"] for message in body["messages"]]

        self.assertEqual(listed("after:1735689602 before:1735689605"), ["m00002", "m00003", "m00004"])
        self.assertEqual(listed("after:1000000000 before:1735689600"), [])
        self.assertEqual(listed("after:1735689600")[0], "m00000")

    def test_endpoints_do_not_cross_kinds(self):
        self.assertEqual(self.resolve(self.open(GMAIL))[0], 403)
        self.assertEqual(self.token(self.open(POSTGRES))[0], 403)

    def test_wrong_ended_and_expired_attempts_are_refused(self):
        attempt = self.open(POSTGRES)
        self.assertEqual(self.resolve({**attempt, "client_secret": secrets.token_urlsafe(32)})[0], 401)
        self.assertEqual(self.resolve({**attempt, "workspace_id": str(uuid.uuid4())})[0], 401)
        self.control("attempts/settle", {**SCOPE, "attempt_id": attempt["client_id"], "status": "settled"})
        self.assertEqual(self.resolve(attempt)[0], 401)
        short = self.open(POSTGRES, seconds=0.3)
        time.sleep(0.4)
        self.assertEqual(self.resolve(short)[0], 401)

    def test_requests_are_strict(self):
        attempt = self.open(GMAIL)
        self.assertEqual(self.token(attempt, refresh_token="x")[0], 400)
        self.assertEqual(self.resolve({**attempt, "extra": "x"})[0], 400)
        form = urlencode({**attempt, "grant_type": "client_credentials"})
        content = {"Content-Type": "application/x-www-form-urlencoded"}
        self.assertEqual(self.call("POST", "/v1/credentials/token?a=b", form, content)[0], 400)
        self.assertEqual(self.call("POST", "/v1/credentials/token", form + "&client_id=x", content)[0], 400)

    def test_control_needs_its_token_and_scope(self):
        body = {**SCOPE, "binding_id": GMAIL}
        self.assertEqual(self.control("bindings/describe", body, token="wrong")[0], 401)
        self.assertEqual(self.control("bindings/describe", {**body, "workspace_id": str(uuid.uuid4())})[0], 404)
        status, described, _ = self.control("bindings/describe", body)
        self.assertEqual((status, described["provider"], described["kind"]), (200, "google", "oauth"))
        self.assertNotIn("value", self.control("bindings/describe", {**SCOPE, "binding_id": POSTGRES})[1])

    def test_an_outage_lasts_as_long_as_asked(self):
        attempt = self.open(GMAIL)
        self.call("POST", "/test/faults", json.dumps({"endpoint": "token", "status": 503, "seconds": 1}))
        self.assertEqual([self.token(attempt)[0] for _ in range(3)], [503] * 3)
        time.sleep(1.1)
        self.assertEqual(self.token(attempt)[0], 200)

    def test_a_disconnected_account_keeps_its_last_token_and_a_revoked_one_does_not(self):
        attempt = self.open(GMAIL)
        headers = {"Authorization": f"Bearer {self.token(attempt)[1]['access_token']}"}
        for status, expected in (("disconnected", 200), ("revoked", 401)):
            self.call("POST", "/test/bindings", json.dumps({"binding_id": GMAIL, "status": status}))
            self.assertEqual(self.token(attempt)[0], 403)
            self.assertEqual(self.call("GET", "/gmail/v1/users/me/profile", headers=headers)[0], expected)

    def test_revoked_binding_and_faults(self):
        attempt = self.open(GMAIL)
        self.call("POST", "/test/faults", json.dumps({"endpoint": "token", "status": 503, "count": 1, "retry_after": 1}))
        status, _, headers = self.token(attempt)
        self.assertEqual((status, headers["Retry-After"]), (503, "1"))
        self.call("POST", "/test/faults", json.dumps({"endpoint": "token", "omit_expires_in": True}))
        self.assertNotIn("expires_in", self.token(attempt)[1])
        self.call("POST", "/test/bindings", json.dumps({"binding_id": GMAIL, "status": "revoked"}))
        self.assertEqual(self.token(attempt)[0], 403)

    def test_journal_holds_no_secret(self):
        attempt = self.open(POSTGRES)
        self.resolve(attempt)
        journal = json.dumps(self.call("GET", "/test/journal")[1])
        self.assertIn("/v1/credentials/resolve", journal)
        for secret in (attempt["client_secret"], "fixture-postgres-password", "fixture-control"):
            self.assertNotIn(secret, journal)


if __name__ == "__main__":
    unittest.main()
