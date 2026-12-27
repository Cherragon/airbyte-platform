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

from fixture import digest_of, serve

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

    def control(self, body, token="fixture-control"):
        return self.call("POST", "/control/admit", json.dumps(body), {"Authorization": f"Bearer {token}"})

    def request(self, binding, seconds=60, secret=None):
        connection = str(uuid.uuid4())
        source = str(uuid.uuid4())
        definition = str(uuid.uuid4())
        workload = str(uuid.uuid4())
        operation = str(uuid.uuid4())
        evidence = {"version": 1, "source_id": source}
        self.authority.register_connection({
            **SCOPE, "connection_id": connection, "definition_id": definition,
            "source_id": source, "groups": {"login": binding},
            "revisions": {"login": self.authority.bindings[binding].get("revision", 0)},
        })
        body = {"connection_id": connection, "definition_id": definition, "workload_ref": workload,
                "operation": "read", "groups": {"login": list(bytes.fromhex(digest_of(secret or secrets.token_urlsafe(32))))},
                "runtime_evidence": evidence}
        self.authority.observe_workloads([{
            **{key: val for key, val in body.items() if key != "groups"},
            "operation_id": operation, "duration": seconds,
        }])
        return body

    def open(self, binding, seconds=60):
        secret = secrets.token_urlsafe(32)
        body = self.request(binding, seconds, secret)
        status, receipt, _ = self.control(body)
        self.assertEqual(status, 200)
        self.opened = body
        self.assertEqual(receipt["operation_id"], self.authority.workloads[body["workload_ref"]]["operation_id"])
        return {**SCOPE, "client_id": receipt["groups"]["login"]["attempt_id"], "client_secret": secret}

    def finish(self, body):
        self.authority.observe_workloads([{"workload_ref": body["workload_ref"], "terminal": True}])

    def token(self, attempt, **extra):
        form = urlencode({**attempt, "grant_type": "client_credentials", **extra})
        return self.call("POST", "/v1/credentials/token", form, {"Content-Type": "application/x-www-form-urlencoded"})

    def resolve(self, attempt):
        return self.call("POST", "/v1/credentials/resolve", json.dumps(attempt), {"Content-Type": "application/json"})

    def test_the_digest_is_of_the_bytes_of_the_secret(self):
        # The same values are in the init container's WorkloadCredentialHydratorTest.
        secret = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"
        right = "630dcd2966c4336691125448bbb25b4ff412a49c732db2c8abc1b8581bd710dd"
        of_the_text = "ea866a757e4c38babfa8127cbe9a409d3e1f93a00ff1488ff735fcf917afffd0"
        self.assertEqual(digest_of(secret), right)
        self.assertEqual(hashlib.sha256(secret.encode()).hexdigest(), of_the_text)
        for binding, collect in ((POSTGRES, self.resolve), (GMAIL, self.token)):
            for digest, status in ((right, 200), (of_the_text, 401)):
                body = self.request(binding)
                body["groups"]["login"] = list(bytes.fromhex(digest))
                status_code, receipt, _ = self.control(body)
                self.assertEqual(status_code, 200)
                attempt = {**SCOPE, "client_id": receipt["groups"]["login"]["attempt_id"], "client_secret": secret}
                self.assertEqual(collect(attempt)[0], status)
                # Padding, another alphabet, spare bits that are not zero, and other lengths.
                for bad in (secret + "=", secret[:-1] + "+", secret[:-1] + "9", secret[:-1], secret + "A"):
                    self.assertEqual(collect({**attempt, "client_secret": bad})[0], 400)

    def test_terminal_workload_cannot_be_admitted_or_reopened(self):
        body = self.request(GMAIL)
        self.finish(body)
        self.assertEqual(self.control(body)[0], 403)
        body = self.request(GMAIL)
        self.assertEqual(self.control(body)[0], 200)
        self.finish(body)
        self.assertEqual(self.control(body)[0], 403)

    def test_replay_is_exact_and_batch_is_atomic(self):
        body = self.request(GMAIL)
        first = self.control(body)[1]
        self.assertEqual(self.control(body)[1], first)
        self.assertEqual(self.control({**body, "groups": {"login": [0] * 32}})[0], 409)
        self.assertEqual(self.control({**body, "groups": {"login": [0] * 32, "extra": [0] * 32}})[0], 403)
        self.assertEqual(len(self.authority.attempts), 1)
        for change in ({"definition_id": str(uuid.uuid4())}, {"connection_id": str(uuid.uuid4())},
                       {"operation": "check"}, {"runtime_evidence": {"source_id": str(uuid.uuid4())}}):
            self.assertEqual(self.control({**body, **change})[0], 403)
        self.assertEqual(self.control({**body, "workload_ref": str(uuid.uuid4())})[0], 503)

    def test_two_groups_are_admitted_together_or_not_at_all(self):
        body = self.request(GMAIL)
        connection = self.authority.connections[body["connection_id"]]
        connection["groups"]["database"] = POSTGRES
        body["groups"]["database"] = [1] * 32
        self.authority.bindings[POSTGRES]["status"] = "revoked"
        self.assertEqual(self.control(body)[0], 403)
        self.assertFalse(self.authority.attempts)
        self.authority.bindings[POSTGRES]["status"] = "active"
        status, receipt, _ = self.control(body)
        self.assertEqual(status, 200)
        self.assertEqual(set(receipt["groups"]), {"login", "database"})
        self.assertNotEqual(receipt["groups"]["login"]["attempt_id"], receipt["groups"]["database"]["attempt_id"])

    def test_changed_binding_requires_new_owner_approval(self):
        body = self.request(POSTGRES)
        self.authority.change({"binding_id": POSTGRES, "details": {"host": "other"}})
        self.assertEqual(self.control(body)[0], 409)
        self.assertEqual(self.control(self.request(POSTGRES))[0], 200)

    def test_resolves_each_material_kind(self):
        for index in (0, 2, 3):
            status, body, headers = self.resolve(self.open(BINDINGS[index]["binding_id"]))
            self.assertEqual((status, body), (200, {"kind": BINDINGS[index]["kind"], "value": BINDINGS[index]["value"]}))
            self.assertEqual(headers["Cache-Control"], "no-store")

    def test_a_json_key_is_given_as_text_or_as_an_object(self):
        document = '{ "type": "service_account", "project_id": "fixture" }'
        self.authority.bindings[API_KEY]["value"] = document
        attempt = self.open(API_KEY)
        for extra, value in (({}, document), ({"value_format": "native"}, document), ({"value_format": "json_object"}, json.loads(document))):
            self.assertEqual(self.resolve(attempt | extra)[:2], (200, {"kind": "api_key", "value": value}))
        self.assertEqual(self.resolve(attempt | {"value_format": "yaml"})[0], 400)

    def test_only_a_json_object_key_is_given_as_an_object(self):
        for value in ("fixture-api-key", "[1]", '"text"'):
            self.authority.bindings[API_KEY]["value"] = value
            self.assertEqual(self.resolve(self.open(API_KEY) | {"value_format": "json_object"})[0], 403)
        for binding in (POSTGRES, STRUCTURED, GMAIL):
            self.assertEqual(self.resolve(self.open(binding) | {"value_format": "json_object"})[0], 403)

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
        self.finish(self.opened)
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
        body = self.request(GMAIL)
        self.assertEqual(self.control(body, token="wrong")[0], 401)
        self.assertEqual(self.control({**body, "connection_id": str(uuid.uuid4())})[0], 403)
        self.assertEqual(self.control(body)[0], 200)
        self.assertEqual(self.call("POST", "/control/v1/attempts/open", json.dumps(body))[0], 404)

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
