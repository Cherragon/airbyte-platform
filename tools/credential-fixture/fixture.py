#!/usr/bin/env python3
"""Fake account service and fake provider, for tests only.

Implements the wire contract in Account's `credential-token.v1.yaml` for
`/v1/credentials/token` and `/v1/credentials/resolve`, plus a plain HTTP version of the control
operations Airbyte needs (describe, open, settle). It holds fake data only. Never deploy it.

A binding with a `value` is stored material, and one without is a login that gives out tokens.

Standard library only, so any repository or container with Python 3.11+ can run it:

    python3 fixture.py --bindings bindings.example.json --port 8600
"""

import argparse
import hashlib
import hmac
import json
import re
import secrets
import ssl
import threading
import time
import uuid
from base64 import urlsafe_b64decode, urlsafe_b64encode
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, parse_qsl, urlsplit

PROVIDER_TOKEN_PATHS = {"/token", "/o/oauth2/token"}  # at oauth2.googleapis.com and accounts.google.com
FIRST_MESSAGE = 1735689600  # 2025-01-01, in seconds
MAX_BODY = 4096
# 32 bytes in base64url without padding. The last character holds two unused bits, which must be zero.
SECRET_PATTERN = re.compile(r"[A-Za-z0-9_-]{42}[AEIMQUYcgkosw048]")
TOKEN_FIELDS = {"tenant_id", "workspace_id", "grant_type", "client_id", "client_secret"}
RESOLVE_FIELDS = {"tenant_id", "workspace_id", "client_id", "client_secret"}
OPERATIONS = {"check", "discover", "read"}
# Everything that identifies an attempt. Settling it needs all of these, as they were when it was opened.
IDENTITY_UUIDS = ("tenant_id", "workspace_id", "resource_id", "installation_id", "deployment_epoch", "attempt_id", "operation_id")


class Refused(Exception):
    def __init__(self, status, error, headers=None):
        super().__init__(error)
        self.status, self.error, self.headers = status, error, headers or {}


def is_uuid(value):
    try:
        return isinstance(value, str) and str(uuid.UUID(value)) == value and uuid.UUID(value).int != 0
    except ValueError:
        return False


def parse_time(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("a time needs a zone")
    return parsed.timestamp()


def unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate field")
    return result


def digest_of(secret):
    """The digest of a launch secret is over the bytes that it encodes, not over its text."""
    return hashlib.sha256(urlsafe_b64decode(secret + "=")).hexdigest()


class Authority:
    """Bindings, attempts and issued provider tokens. All state is in memory."""

    def __init__(self, bindings):
        self.lock = threading.RLock()
        self.bindings = {binding["binding_id"]: dict(binding) for binding in bindings}
        self.attempts = {}
        self.tokens = {}
        self.current = {}
        self.faults = []
        self.journal = []

    def record(self, **event):
        with self.lock:
            self.journal.append({"at": time.time(), **event})

    def add_fault(self, fault):
        """Makes an endpoint fail for the next call, for `count` calls, or for `seconds`."""
        with self.lock:
            self.faults.append(fault | ({"until": time.time() + fault["seconds"]} if "seconds" in fault else {}))

    def take_fault(self, endpoint):
        with self.lock:
            for fault in self.faults:
                if "until" in fault:
                    if fault["endpoint"] == endpoint and time.time() < fault["until"]:
                        return dict(fault)
                    continue
                if fault["endpoint"] == endpoint and fault.get("count", 1) > 0:
                    fault["count"] = fault.get("count", 1) - 1
                    return dict(fault)
        return {}

    # Control operations.

    def binding(self, body):
        binding = self.bindings.get(body.get("binding_id"))
        if (
            binding is None
            or binding["tenant_id"] != body.get("tenant_id")
            or binding["workspace_id"] != body.get("workspace_id")
        ):
            raise Refused(404, "not_found")
        return binding

    @staticmethod
    def version(binding):
        """Changes with every change to the binding. Says nothing about its secret."""
        return hashlib.sha256(f"{binding['binding_id']}/{binding.get('revision', 0)}".encode()).hexdigest()

    def change(self, changes):
        with self.lock:
            binding = self.bindings.setdefault(changes["binding_id"], {})
            binding.update(changes)
            binding["revision"] = binding.get("revision", 0) + 1

    def describe(self, body):
        with self.lock:
            binding = self.binding(body)
            return {
                "binding_id": binding["binding_id"],
                "name": binding.get("name", binding["provider"]),
                "provider": binding["provider"],
                "kind": binding["kind"],
                "status": binding.get("status", "active"),
                "issues_tokens": "value" not in binding,
                "scopes": binding.get("scopes", []),
                "details": binding.get("details", {}),
                "parts": self.parts(binding),
                "authority_version": self.version(binding),
            }

    @staticmethod
    def parts(binding):
        if binding["kind"] == "username_password":
            return ["password", "username"]
        if binding["kind"] == "structured":
            return sorted(set(binding["value"]) | {"value"})
        return ["value"]

    @staticmethod
    def identity(body):
        if body.get("operation") not in OPERATIONS or not all(is_uuid(body.get(name)) for name in IDENTITY_UUIDS):
            raise Refused(400, "invalid_request")
        return {name: body[name] for name in (*IDENTITY_UUIDS, "operation")}

    @staticmethod
    def receipt(attempt):
        """What the authority has recorded, which is not always what was asked for."""
        if attempt["status"] == "admitted" and attempt["expires_at"] <= time.time():
            attempt["status"] = "expired"
        expiry = {"expires_at": attempt["request"]["expires_at"]} if attempt["request"] else {}
        return {"attempt_id": attempt["identity"]["attempt_id"], "status": attempt["status"], "generation": attempt["generation"], **expiry}

    def open(self, body):
        identity = self.identity(body)
        digest = body.get("authentication_digest")
        if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise Refused(400, "invalid_request")
        try:
            expires_at = parse_time(body["expires_at"])
        except (KeyError, TypeError, ValueError, AttributeError):
            raise Refused(400, "invalid_request") from None
        request = {name: body.get(name) for name in ("binding_id", "authentication_digest", "expected_authority_version", "expires_at")}
        with self.lock:
            existing = self.attempts.get(identity["attempt_id"])
            if existing is not None:
                # A settlement that came first has no request. The attempt stays ended.
                if existing["identity"] != identity or existing["request"] not in (None, request):
                    raise Refused(409, "conflict")
                return self.receipt(existing)
            binding = self.binding(body)
            if expires_at <= time.time():
                raise Refused(400, "invalid_request")
            if binding.get("status", "active") != "active":
                raise Refused(403, "access_denied")
            if request["expected_authority_version"] != self.version(binding):
                raise Refused(409, "authority_changed")
            attempt = {"identity": identity, "request": request, "expires_at": expires_at, "status": "admitted", "generation": 1}
            self.attempts[identity["attempt_id"]] = attempt
            return self.receipt(attempt)

    def settle(self, body):
        identity = self.identity(body)
        if body.get("status") not in {"settled", "canceled"}:
            raise Refused(400, "invalid_request")
        with self.lock:
            attempt = self.attempts.get(identity["attempt_id"])
            if attempt is None:
                # Recorded even though it was never opened, so that a late request cannot open it.
                scope = (identity["tenant_id"], identity["workspace_id"])
                if not any((b["tenant_id"], b["workspace_id"]) == scope for b in self.bindings.values()):
                    raise Refused(404, "not_found")
                attempt = {"identity": identity, "request": None, "expires_at": 0, "status": body["status"], "generation": 1}
                self.attempts[identity["attempt_id"]] = attempt
            elif attempt["identity"] != identity:
                raise Refused(404, "not_found")
            elif self.receipt(attempt)["status"] == "admitted":
                attempt["status"] = body["status"]
                attempt["generation"] += 1
            return self.receipt(attempt)

    # Data operations, as in credential-token.v1.yaml.

    def authenticate(self, fields):
        if not all(is_uuid(fields.get(name)) for name in ("tenant_id", "workspace_id", "client_id")):
            raise Refused(400, "invalid_request")
        secret = fields.get("client_secret")
        if not isinstance(secret, str) or not SECRET_PATTERN.fullmatch(secret):
            raise Refused(400, "invalid_request")
        attempt = self.attempts.get(fields["client_id"])
        if (
            attempt is None
            or attempt["request"] is None
            or not hmac.compare_digest(attempt["request"]["authentication_digest"], digest_of(secret))
            or any(attempt["identity"][name] != fields[name] for name in ("tenant_id", "workspace_id"))
            or self.receipt(attempt)["status"] != "admitted"
        ):
            raise Refused(401, "invalid_client")
        binding = self.bindings[attempt["request"]["binding_id"]]
        if binding.get("status", "active") != "active":
            raise Refused(403, "access_denied")
        return attempt, binding

    def token(self, fields):
        if set(fields) != TOKEN_FIELDS or fields["grant_type"] != "client_credentials":
            raise Refused(400, "invalid_request")
        with self.lock:
            attempt, binding = self.authenticate(fields)
            if "value" in binding:
                raise Refused(403, "access_denied")
            now = time.time()
            ttl = binding.get("token_ttl_seconds", 3600)
            token, expires_at = self.current.get(binding["binding_id"], (None, 0))
            # Account also refuses to hand out a token that is about to expire.
            if token is None or (ttl is not None and expires_at - now < ttl / 4):
                token = "fixture-access-" + secrets.token_urlsafe(24)
                expires_at = None if ttl is None else now + ttl
                self.current[binding["binding_id"]] = (token, expires_at or 0)
                self.tokens[token] = {"binding_id": binding["binding_id"], "expires_at": expires_at}
            response = {"access_token": token, "token_type": "Bearer"}
            if ttl is not None:
                usable = min((expires_at - now) / 2, attempt["expires_at"] - now)
                response["expires_in"] = max(1, int(usable))
            return response

    def resolve(self, fields):
        if set(fields) != RESOLVE_FIELDS:
            raise Refused(400, "invalid_request")
        with self.lock:
            _, binding = self.authenticate(fields)
            if "value" not in binding:
                raise Refused(403, "access_denied")
            return {"kind": binding["kind"], "value": binding["value"]}

    def valid_provider_token(self, header):
        token = (header or "").removeprefix("Bearer ")
        with self.lock:
            issued = self.tokens.get(token)
            if issued is None:
                return False
            # "disconnected" ends access at the account service only. "revoked" ends it at the provider too.
            accepted = self.bindings[issued["binding_id"]].get("status") != "revoked"
            return accepted and (issued["expires_at"] is None or issued["expires_at"] > time.time())


class FakeGmail:
    """The Gmail API routes that `source-gmail` reads."""

    def __init__(self, messages, page_size, delay):
        self.messages, self.page_size, self.delay = messages, page_size, delay

    @staticmethod
    def message(index):
        text = urlsafe_b64encode(f"message {index}".encode()).decode()
        return {
            "id": f"m{index:05d}",
            "threadId": f"t{index:05d}",
            "labelIds": ["INBOX"],
            "snippet": f"message {index}",
            "historyId": str(index),
            "internalDate": str((FIRST_MESSAGE + index) * 1000),
            "payload": {"partId": "", "mimeType": "text/plain", "body": {"size": 10, "data": text}},
            "sizeEstimate": 100,
        }

    def listing(self, kind, prefix, query, size):
        # Message times are one second apart, so a date filter selects a range of indexes.
        limits = dict(term.split(":") for term in query.get("q", [""])[0].split())
        first = max(0, int(limits.get("after", FIRST_MESSAGE)) - FIRST_MESSAGE)
        size = max(first, min(size, int(limits.get("before", FIRST_MESSAGE + size)) - FIRST_MESSAGE))
        start = int(query.get("pageToken", [first])[0])
        end = min(start + self.page_size, size)
        items = [{"id": f"{prefix}{i:05d}", "threadId": f"t{i:05d}"} for i in range(start, end)]
        result = {kind: items, "resultSizeEstimate": size - first}
        if end < size:
            result["nextPageToken"] = str(end)
        return result

    def get(self, path, query):
        time.sleep(self.delay)
        parts = path.removeprefix("/gmail/v1/users/").split("/")[1:]
        if parts == ["profile"]:
            return {"emailAddress": "fixture@example.test", "messagesTotal": self.messages, "threadsTotal": self.messages, "historyId": "1"}
        if parts == ["messages"]:
            return self.listing("messages", "m", query, self.messages)
        if parts == ["threads"]:
            return self.listing("threads", "t", query, self.messages)
        if len(parts) == 2 and parts[0] == "messages":
            return self.message(int(parts[1][1:]))
        if len(parts) == 2 and parts[0] == "threads":
            index = int(parts[1][1:])
            return {"id": parts[1], "historyId": str(index), "messages": [self.message(index)]}
        if parts == ["labels"]:
            return {"labels": [{"id": "INBOX", "name": "INBOX", "type": "system"}]}
        if len(parts) == 2 and parts[0] == "labels":
            return {"id": parts[1], "name": parts[1], "type": "system", "messagesTotal": self.messages}
        if parts == ["drafts"]:
            return {"drafts": []}
        raise Refused(404, "not_found")


def handler(authority, gmail, control_token):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "credential-fixture"

        def log_message(self, *_):
            """Requests go to the journal, which never holds a secret."""

        def reply(self, status, body, headers=None):
            raw = json.dumps(body).encode()
            self.send_response(status)
            for name, value in {
                "Content-Type": "application/json",
                "Content-Length": str(len(raw)),
                "Cache-Control": "no-store",
                "Pragma": "no-cache",
                **(headers or {}),
            }.items():
                self.send_header(name, value)
            self.end_headers()
            self.wfile.write(raw)

        def body(self):
            length = int(self.headers.get("Content-Length") or 0)
            if length > MAX_BODY and not self.path.startswith("/test/"):
                self.close_connection = True
                raise Refused(400, "invalid_request")
            return self.rfile.read(length)

        def json_body(self):
            try:
                body = json.loads(self.body(), object_pairs_hook=unique_object)
            except ValueError:
                raise Refused(400, "invalid_request") from None
            if not isinstance(body, dict):
                raise Refused(400, "invalid_request")
            return body

        def form_body(self):
            media_type = (self.headers.get("Content-Type") or "").split(";")[0].strip()
            if media_type != "application/x-www-form-urlencoded":
                self.body()
                raise Refused(400, "invalid_request")
            try:
                return unique_object(parse_qsl(self.body().decode("ascii"), keep_blank_values=True, strict_parsing=True))
            except ValueError:
                raise Refused(400, "invalid_request") from None

        def data(self, endpoint, read_fields, operation):
            fields = read_fields()
            fault = authority.take_fault(endpoint)
            time.sleep(fault.get("delay", 0))
            if urlsplit(self.path).query or self.headers.get("Authorization"):
                raise Refused(400, "invalid_request")
            if fault.get("status"):
                error = {401: "invalid_client", 403: "access_denied", 400: "invalid_request"}.get(fault["status"], "temporarily_unavailable")
                retry = {"Retry-After": str(fault["retry_after"])} if "retry_after" in fault else {}
                raise Refused(fault["status"], error, retry)
            response = operation(fields)
            if fault.get("omit_expires_in"):
                response.pop("expires_in", None)
            return response

        def control(self, operation):
            body = self.json_body()
            expected = f"Bearer {control_token}"
            if not hmac.compare_digest(self.headers.get("Authorization") or "", expected):
                raise Refused(401, "unauthenticated")
            fault = authority.take_fault("control")
            if fault.get("status"):
                raise Refused(fault["status"], "temporarily_unavailable")
            return operation(body)

        def route(self, method):
            path = urlsplit(self.path).path
            if method == "POST":
                if path == "/v1/credentials/token":
                    return self.data("token", self.form_body, authority.token)
                if path == "/v1/credentials/resolve":
                    return self.data("resolve", self.json_body, authority.resolve)
                if path == "/control/v1/bindings/describe":
                    return self.control(authority.describe)
                if path == "/control/v1/attempts/open":
                    return self.control(authority.open)
                if path == "/control/v1/attempts/settle":
                    return self.control(authority.settle)
                if path in PROVIDER_TOKEN_PATHS:
                    # Stands in for the provider's own token URLs. A managed connector must never call them.
                    self.body()
                    raise Refused(400, "invalid_grant")
                if path == "/test/faults":
                    authority.add_fault(self.json_body())
                    return {"ok": True}
                if path == "/test/bindings":
                    authority.change(self.json_body())
                    return {"ok": True}
            if method == "GET":
                if path == "/health":
                    return {"ok": True}
                if path == "/test/journal":
                    return {"events": authority.journal}
                if path == "/test/attempts":
                    return {
                        "attempts": {
                            key: attempt["identity"] | authority.receipt(attempt) | {"binding_id": (attempt["request"] or {}).get("binding_id")}
                            for key, attempt in authority.attempts.items()
                        }
                    }
                if path.startswith("/gmail/v1/users/"):
                    if not authority.valid_provider_token(self.headers.get("Authorization")):
                        raise Refused(401, "UNAUTHENTICATED")
                    return gmail.get(path, parse_qs(urlsplit(self.path).query))
            self.body()
            raise Refused(404, "not_found")

        def handle_method(self, method):
            path, status, headers = urlsplit(self.path).path, 200, {}
            try:
                body = self.route(method)
            except Refused as refused:
                status, body, headers = refused.status, {"error": refused.error}, refused.headers
            if not path.startswith("/test/") and path != "/health":
                authority.record(method=method, path=path, status=status)
            self.reply(status, body, headers)

        def do_GET(self):
            self.handle_method("GET")

        def do_POST(self):
            self.handle_method("POST")

    return Handler


def serve(bindings, host="127.0.0.1", port=0, control_token="fixture-control", messages=60, page_size=10, delay=0.0):
    """Bind the fixture. Returns the server and its authority; the caller runs `serve_forever`."""
    authority = Authority(bindings)
    server = ThreadingHTTPServer((host, port), handler(authority, FakeGmail(messages, page_size, delay), control_token))
    server.daemon_threads = True
    return server, authority


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bindings", required=True, help="JSON file with a list of bindings")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8600)
    parser.add_argument("--tls-port", type=int, help="also serve HTTPS on this port, with the same state")
    parser.add_argument("--control-token", default="fixture-control")
    parser.add_argument("--cert")
    parser.add_argument("--key")
    parser.add_argument("--messages", type=int, default=60, help="fake Gmail messages")
    parser.add_argument("--page-size", type=int, default=10)
    parser.add_argument("--delay", type=float, default=0.0, help="seconds each fake Gmail call takes")
    args = parser.parse_args()
    with open(args.bindings, encoding="utf-8") as file:
        bindings = json.load(file)
    server, _ = serve(bindings, args.host, args.port, args.control_token, args.messages, args.page_size, args.delay)
    if args.tls_port:
        secure = ThreadingHTTPServer((args.host, args.tls_port), server.RequestHandlerClass)
        secure.daemon_threads = True
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(args.cert, args.key)
        secure.socket = context.wrap_socket(secure.socket, server_side=True)
        threading.Thread(target=secure.serve_forever, daemon=True).start()
    print(f"credential fixture on {args.host}:{server.server_address[1]}, started {datetime.now(timezone.utc).isoformat()}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
