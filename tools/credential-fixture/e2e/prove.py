#!/usr/bin/env python3
"""Proves that Airbyte runs connectors with accounts held by an external service.

Usage: prove.py <work-dir> [versions] [unmanaged] [postgres] [refresh] [fencing] [gmail] [outage] [disconnected] [revoked] [secrets]

Uses the cluster made by up.sh with the same work directory. With no names it runs every scenario.
To save time, one run may do `postgres refresh` while another does `gmail outage disconnected revoked`,
because they use different accounts. The others must run alone, and `secrets` last.
`versions` only selects the connector releases, so that inventory.py can measure and approve them.
"""

import base64
import contextlib
import json
import subprocess
import sys
import time
import threading
import uuid
import urllib.error
import urllib.request
from pathlib import Path
from urllib.parse import urlsplit

WORK = Path(sys.argv[1]).resolve()
SCENARIOS = sys.argv[2:] or ["unmanaged", "postgres", "refresh", "fencing", "gmail", "outage", "disconnected", "revoked", "secrets"]

TENANT, WORKSPACE = "7d1b6a30-2f43-4a0c-8a1e-5a1f6f0d1001", "7d1b6a30-2f43-4a0c-8a1e-5a1f6f0d2001"
POSTGRES_ACCOUNT, GMAIL_ACCOUNT = "0b9f5a52-6c0e-4a39-9a53-0c1f4b7f1a01", "0b9f5a52-6c0e-4a39-9a53-0c1f4b7f1a02"
SOURCE_POSTGRES, SOURCE_GMAIL = "decd338e-5647-4c0b-adf4-da0e75f5a750", "f7833dac-fc18-4feb-a2a9-94b22001edc6"
DESTINATION_POSTGRES = "25c5221d-dce2-4163-ade9-739ef790f503"
MASK = "**********"
PROVIDER_TOKEN_URLS = ["https://oauth2.googleapis.com/token", "https://accounts.google.com/o/oauth2/token"]
LAUNCHER = "deploy/airbyte-workload-launcher"
DB = "example-db.fixture.svc.cluster.local"


def kubectl(*args, text=None):
    command = ["kubectl", "--kubeconfig", str(WORK / "kubeconfig"), *args]
    return subprocess.run(command, input=text, capture_output=True, text=True, check=True).stdout


def sql(query, namespace="fixture", target="deploy/example-db", user="postgres", database="example"):
    return kubectl("-n", namespace, "exec", target, "--", "psql", "-U", user, "-d", database, "-Atc", query).strip()


def request(url, body=None, token=None, timeout=900):
    headers = {"Content-Type": "application/json"} | ({"Authorization": f"Bearer {token}"} if token else {})
    data = None if body is None else json.dumps(body).encode()
    try:
        with urllib.request.urlopen(urllib.request.Request(url, data, headers), timeout=timeout) as response:
            return response.status, json.loads(response.read() or b"{}")
    except urllib.error.HTTPError as error:
        raw = error.read()
        try:
            return error.code, json.loads(raw)
        except ValueError:
            return error.code, {"raw": raw.decode(errors="replace")[:500]}


def check(condition, what, detail=""):
    print(f"  {'ok  ' if condition else 'FAIL'} {what}" + (f": {detail}" if detail and not condition else ""), flush=True)
    if not condition:
        raise SystemExit(1)


class Airbyte:
    def __init__(self):
        secret = json.loads(kubectl("-n", "airbyte", "get", "secret", "airbyte-auth-secrets", "-o", "json"))["data"]
        self.login = {
            "client_id": base64.b64decode(secret["instance-admin-client-id"]).decode(),
            "client_secret": base64.b64decode(secret["instance-admin-client-secret"]).decode(),
        }
        self.workspace = self("workspaces/list_by_organization_id", {"organizationId": "00000000-0000-0000-0000-000000000000"})["workspaces"][0]["workspaceId"]

    def raw(self, path, body):
        # Tokens last minutes, so each call uses a new one.
        status, token = request(f"{API}/api/v1/applications/token", self.login)
        check(status == 200, "log in to Airbyte", token) if status != 200 else None
        return request(f"{API}/api/v1/{path}", body, token["access_token"])

    def __call__(self, path, body):
        status, response = self.raw(path, body)
        if status >= 300:
            check(False, f"call {path}", f"{status} {json.dumps(response)[:1500]}")
        return response

    def source(self, name, definition, config, binding=None, profile=None):
        connection_id = str(uuid.uuid4())
        if binding:
            config = config | {"__credential_admission": {
                "tenant_id": TENANT, "workspace_id": WORKSPACE, "connection_id": connection_id,
                "definition_id": definition, "groups": {"login": binding},
            }}
        body = {
            "workspaceId": self.workspace,
            "sourceDefinitionId": definition,
            "connectionConfiguration": config,
        } | ({"credentialBindings": [{"bindingId": binding, "profile": profile}]} if binding else {})
        if not binding:
            result = self("scheduler/sources/check_connection", body)
            check(result["status"] == "succeeded", "ordinary CHECK works before saving", result)
            return self("sources/create", body | {"name": name})
        source = self("sources/create", body | {"name": name})
        source_id = source["sourceId"]
        # The test owner independently binds the authorized connection to the persisted source.
        fixture("/test/connections", {
            "connection_id": connection_id, "source_id": source_id, "definition_id": definition,
            "tenant_id": TENANT, "workspace_id": WORKSPACE, "groups": {"login": binding},
            "revisions": {"login": fixture("/test/binding-revisions")["revisions"][binding]},
        })
        result = self("sources/check_connection", {"sourceId": source_id})
        check(result["status"] == "succeeded", "managed CHECK uses the persisted source", result)
        return source

    def discover(self, source_id):
        result = self("sources/discover_schema", {"sourceId": source_id, "disable_cache": True})
        check(bool(result.get("catalog")), "DISCOVER finds streams", json.dumps(result)[:1500])
        return result

    def connection(self, name, source_id, streams, cursor=None):
        # Rows of an earlier run would look like duplicates.
        sql(f"DROP SCHEMA IF EXISTS {name} CASCADE")
        found = self.discover(source_id)
        catalog = found["catalog"]
        for stream in catalog["streams"]:
            selected = stream["stream"]["name"] in streams
            stream["config"] |= {"selected": selected, "syncMode": "full_refresh", "destinationSyncMode": "overwrite"}
            if cursor:
                stream["config"] |= {
                    "syncMode": "incremental", "destinationSyncMode": "append_dedup", "cursorField": [cursor], "primaryKey": [[cursor]],
                }
        catalog["streams"] = [s for s in catalog["streams"] if s["config"]["selected"]]
        check(len(catalog["streams"]) == len(streams), f"streams {streams} exist")
        destination = self(
            "destinations/create",
            {
                "workspaceId": self.workspace,
                "name": name,
                "destinationDefinitionId": DESTINATION_POSTGRES,
                "connectionConfiguration": {
                    "host": DB, "port": 5432, "database": "example", "schema": name, "username": "writer",
                    "password": "writer-password", "ssl_mode": {"mode": "disable"}, "tunnel_method": {"tunnel_method": "NO_TUNNEL"},
                },
            },
        )
        return self(
            "connections/create",
            {
                "name": name, "sourceId": source_id, "destinationId": destination["destinationId"], "syncCatalog": catalog,
                "sourceCatalogId": found["catalogId"], "scheduleType": "manual", "status": "active",
                "namespaceDefinition": "destination", "prefix": "",
            },
        )["connectionId"]

    def start(self, connection_id):
        return self("connections/sync", {"connectionId": connection_id})["job"]["id"]

    def wait(self, job_id, minutes=20):
        deadline = time.time() + minutes * 60
        while time.time() < deadline:
            job = self("jobs/get", {"id": job_id})
            if job["job"]["status"] in ("succeeded", "failed", "cancelled"):
                return job
            time.sleep(5)
        check(False, f"job {job_id} finishes within {minutes} minutes")

    def sync(self, connection_id):
        job = self.wait(self.start(connection_id))
        check(job["job"]["status"] == "succeeded", "the sync succeeds", json.dumps(failures(job))[:2000])
        return job

    def refresh(self, connection_id):
        job = self.wait(self("connections/refresh", {"connectionId": connection_id, "refreshMode": "Truncate"})["job"]["id"])
        kind, status = job["job"]["configType"], job["job"]["status"]
        check((kind, status) == ("refresh", "succeeded"), "the refresh succeeds", f"{kind} {status} {json.dumps(failures(job))[:2000]}")


def failures(job):
    return [
        {key: failure.get(key) for key in ("failureOrigin", "failureType", "externalMessage", "internalMessage")}
        for attempt in job["attempts"]
        for failure in ((attempt.get("attempt") or attempt).get("failureSummary") or {}).get("failures", [])
    ]


def fixture(path, body=None):
    status, response = request(f"{FIXTURE}{path}", body)
    check(status == 200, f"fixture {path}", response) if status != 200 else None
    return response


def journal():
    return fixture("/test/journal")["events"]


def calls(events, path):
    return [event for event in events if event["path"] == path]


def saved_config(source_id):
    return json.loads(sql(f"SELECT configuration FROM actor WHERE id = '{source_id}'", "airbyte", "airbyte-db-0", "airbyte", "db-airbyte"))


def observe_owner(stop, started_at):
    """Simulate Contexts' independent workload lookup and terminal settlement in the local proof."""
    query = (
        "SELECT coalesce(json_agg(json_build_object('workload_ref',id,'operation_id',auto_id,"
        "'type',type,'status',status,'payload',input_payload)), '[]'::json) FROM workload "
        f"WHERE updated_at >= to_timestamp({started_at}) AND type IN ('check','discover','sync')"
    )
    while not stop.is_set():
        rows = json.loads(sql(query, "airbyte", "airbyte-db-0", "airbyte", "db-airbyte"))
        observed = []
        for row in rows:
            payload, kind = json.loads(row["payload"]), row["type"]
            if kind == "sync":
                config, actor, launcher = (payload.get(k, {}) for k in (
                    "sourceConfiguration", "connectionContext", "sourceLauncherConfig"))
                operation, source_id, definition_id = "read", actor.get("sourceId"), actor.get("sourceDefinitionId")
            else:
                info = payload.get("checkConnectionInput" if kind == "check" else "discoverCatalogInput", {})
                if kind == "check" and info.get("actorType") != "source":
                    continue
                config, actor, launcher = info.get("connectionConfiguration", {}), info.get("actorContext", {}), payload.get("launcherConfig", {})
                operation, source_id, definition_id = kind, actor.get("actorId"), actor.get("actorDefinitionId")
            correlation = config.get("__credential_admission")
            selection = launcher.get("managedCredentialSelection")
            if not correlation or not selection:
                continue
            evidence = {"version": 1, "source_id": source_id}
            for target, key in {
                "definition_version_id": "definitionVersionId", "source_image": "pinnedSourceImage",
                "runtime_image": "runtimeImage", "runtime_release_id": "runtimeReleaseId",
                "runtime_version": "runtimeVersion", "spec_sha256": "specSha256",
                "manifest_sha256": "manifestSha256", "profile_revisions": "profileRevisions",
                "approvals": "approvals", "authenticators": "authenticators",
            }.items():
                evidence[target] = selection.get(key)
            observed.append({
                "workload_ref": row["workload_ref"], "operation_id": row["operation_id"],
                "operation": operation, "connection_id": correlation["connection_id"],
                "definition_id": definition_id, "runtime_evidence": evidence,
                "terminal": row["status"] in ("success", "failure", "cancelled"),
            })
        if observed:
            fixture("/test/workloads", {"workloads": observed})
        stop.wait(1)


def all_attempts_end(account):
    deadline = time.time() + 150
    while time.time() < deadline:
        attempts = fixture("/test/attempts")["attempts"]
        active = [a for key, a in attempts.items() if a["status"] == "admitted" and a["binding_id"] == account and key not in EARLIER]
        if not active:
            break
        time.sleep(5)
    check(not active, "every job's access has ended", active)


def versions(airbyte):
    for definition, tag in ((SOURCE_POSTGRES, "3.8.11"), (SOURCE_GMAIL, "0.0.52")):
        airbyte("source_definitions/update", {"sourceDefinitionId": definition, "workspaceId": airbyte.workspace, "dockerImageTag": tag})
    print("  ok   the connector releases of this proof are selected")


def postgres_config():
    return {
        "database": "example", "schemas": ["shop"], "username": "fixture_reader", "host": DB, "port": 5432, "ssl_mode": {"mode": "disable"},
        "replication_method": {"method": "Standard"}, "tunnel_method": {"tunnel_method": "NO_TUNNEL"},
    }


def unmanaged(airbyte):
    """The same connector with a typed login works as it always did."""
    before = len(journal())
    config = postgres_config() | {"host": DB, "port": 5432, "username": "postgres", "password": "postgres"}
    source_id = airbyte.source("pg unmanaged", SOURCE_POSTGRES, config)["sourceId"]
    connection = airbyte.connection("unmanaged_out", source_id, ["orders"], cursor="id")
    airbyte.sync(connection)
    airbyte.refresh(connection)
    rows = sql("SELECT count(*), count(DISTINCT id) FROM unmanaged_out.orders")
    check(rows == "1000|1000", "all 1000 rows arrive once", rows)
    check(not [e for e in journal()[before:] if not e["path"].startswith("/test/")], "the account service is never asked")


def postgres_source(airbyte, name):
    return airbyte.source(name, SOURCE_POSTGRES, postgres_config(), POSTGRES_ACCOUNT, "postgres.login")


def refresh(airbyte):
    connection = airbyte.connection("refresh_out", postgres_source(airbyte, "pg refresh")["sourceId"], ["orders"], cursor="id")
    airbyte.sync(connection)
    airbyte.refresh(connection)
    rows = sql("SELECT count(*), count(DISTINCT id) FROM refresh_out.orders")
    check(rows == "1000|1000", "all 1000 rows are there once after the refresh", rows)
    all_attempts_end(POSTGRES_ACCOUNT)


def workloads(job_id):
    """How far each of a job's steps has got, by type."""
    query = f"SELECT type, status FROM workload WHERE id LIKE '%\\_{job_id}\\_0\\_%' ORDER BY created_at"
    return [tuple(row.split("|")) for row in sql(query, "airbyte", "airbyte-db-0", "airbyte", "db-airbyte").splitlines()]


def wait_for_workloads(job_id, reached, what):
    deadline = time.time() + 180
    while time.time() < deadline:
        found = workloads(job_id)
        if reached(found):
            return
        time.sleep(0.5)
    check(False, what, found)


def pause_launcher():
    kubectl("-n", "airbyte", "scale", LAUNCHER, "--replicas=0")
    kubectl("-n", "airbyte", "delete", "pod", "-l", "app.kubernetes.io/name=workload-launcher", "--force", "--grace-period=0")


def fencing(airbyte):
    """A job that waits while its source changes must not run with the changed source."""
    source = postgres_source(airbyte, "pg fencing")
    connection = airbyte.connection("fencing_out", source["sourceId"], ["orders"])

    before = set(fixture("/test/attempts")["attempts"])
    pause_launcher()
    try:
        job_id = airbyte.start(connection)
        wait_for_workloads(job_id, lambda found: bool(found) and found[0][1] == "pending", "workload waits")
        status, _ = airbyte.raw("sources/update", {
            "sourceId": source["sourceId"], "name": "pg fencing",
            "connectionConfiguration": source["connectionConfiguration"] | {"schemas": ["shop", "public"]},
        })
        check(status == 422, "changing an authorized source while queued is refused", status)
        check(set(fixture("/test/attempts")["attempts"]) == before, "queued workload acquired nothing")
    finally:
        kubectl("-n", "airbyte", "scale", LAUNCHER, "--replicas=1")
    job = airbyte.wait(job_id)
    check(job["job"]["status"] == "succeeded", "original authorized workload succeeds", failures(job))
    all_attempts_end(POSTGRES_ACCOUNT)


def postgres(airbyte):
    config = postgres_config()
    reference = f"account:{POSTGRES_ACCOUNT}/postgres.login#password"
    for typed in ({"_secret": reference}, f"secret_coordinate::{reference}"):
        status, _ = airbyte.raw(
            "sources/create",
            {"workspaceId": airbyte.workspace, "sourceDefinitionId": SOURCE_POSTGRES, "name": "typed", "connectionConfiguration": config | {"password": typed}},
        )
        check(status == 422, "a reference typed into a field is refused", status)

    source = postgres_source(airbyte, "pg")
    source_id = source["sourceId"]
    shown = source["connectionConfiguration"]
    check(shown["username"] == shown["password"] == MASK, "Airbyte shows a mask", shown)
    check((shown["host"], shown["port"]) == (DB, 5432), "the account says which database it is for", shown)
    check(source["credentialBindings"] == [{"bindingId": POSTGRES_ACCOUNT, "profile": "postgres.login"}], "Airbyte shows which account is used")
    saved = saved_config(source_id)
    check(saved["password"] == {"_secret": reference}, "the database holds only a reference", saved)

    airbyte("sources/update", {"sourceId": source_id, "name": "pg renamed", "connectionConfiguration": shown})
    check(saved_config(source_id) == saved, "saving the form again keeps the reference")
    for change in ({"host": "elsewhere.example.test"}, {"tunnel_method": {"tunnel_method": "SSH_PASSWORD_AUTH", "tunnel_host": "elsewhere.example.test"}}):
        status, _ = airbyte.raw("sources/update", {"sourceId": source_id, "name": "pg", "connectionConfiguration": shown | change})
        check(status == 422 and saved_config(source_id) == saved, f"the password cannot be sent elsewhere by changing {next(iter(change))}", status)
    result = airbyte("sources/check_connection", {"sourceId": source_id})
    check(result["status"] == "succeeded", "CHECK works on the saved source", json.dumps(result)[:1500])

    airbyte.sync(airbyte.connection("shop_out", source_id, ["orders"]))
    check(sql("SELECT count(*), count(DISTINCT id) FROM shop_out.orders") == "1000|1000", "all 1000 rows arrive once")
    all_attempts_end(POSTGRES_ACCOUNT)


def gmail_source(airbyte, name):
    return airbyte.source(name, SOURCE_GMAIL, {"include_spam_and_trash": False}, GMAIL_ACCOUNT, "gmail.token.top-level")["sourceId"]


def gmail_count(schema):
    return sql(f"SELECT count(*), count(DISTINCT id) FROM {schema}.messages_details")


def provider_token_calls(events):
    return [event for url in PROVIDER_TOKEN_URLS for event in calls(events, urlsplit(url).path)]


def provider_token_calls_are_noticed():
    """Calls the provider's token URLs on purpose, so that seeing no calls later means something."""
    before = len(journal())
    code = (
        "import ssl, sys, urllib.request as u\n"
        "ca = ssl.create_default_context(cadata=sys.stdin.read())\n"
        "for url in sys.argv[1:]:\n"
        "    try: u.urlopen(u.Request(url, b'x=y'), context=ca, timeout=10)\n"
        "    except u.HTTPError: pass\n"
    )
    ca = (WORK / "ca.pem").read_text()
    kubectl("-n", "fixture", "exec", "-i", "deploy/credential-fixture", "--", "python", "-c", code, *PROVIDER_TOKEN_URLS, text=ca)
    check(len(provider_token_calls(journal()[before:])) == len(PROVIDER_TOKEN_URLS), "calls to the provider's own token URLs are noticed")


def gmail(airbyte):
    provider_token_calls_are_noticed()
    source_id = gmail_source(airbyte, "gmail")
    saved = saved_config(source_id)
    connection = airbyte.connection("gmail_out", source_id, ["messages_details"])
    before = len(journal())
    airbyte.sync(connection)
    events = journal()[before:]
    tokens = [e for e in calls(events, "/v1/credentials/token") if e["status"] == 200]
    check(len(tokens) >= 4, "the connector renews its token at least three times in one sync", len(tokens))
    check(not provider_token_calls(events), "the provider's own token URLs are never called")
    check(gmail_count("gmail_out") == "400|400", "all 400 messages arrive once", gmail_count("gmail_out"))
    check(saved_config(source_id) == saved, "the saved source is unchanged by the sync")
    all_attempts_end(GMAIL_ACCOUNT)


def wait_for_reading(airbyte, job_id, since):
    """Waits for the job's second token. Its connection check takes the first."""
    deadline, failed = time.time() + 600, []
    while time.time() < deadline and not failed:
        if len(calls(journal()[since:], "/v1/credentials/token")) >= 2:
            return
        failed = failures(airbyte("jobs/get", {"id": job_id}))
        time.sleep(1)
    check(False, "the sync starts to read", failed)


def outage(airbyte):
    connection = airbyte.connection("gmail_outage", gmail_source(airbyte, "gmail outage"), ["messages_details"])
    before = len(journal())
    job_id = airbyte.start(connection)
    wait_for_reading(airbyte, job_id, before)
    fixture("/test/faults", {"endpoint": "token", "status": 503, "seconds": 120})
    job = airbyte.wait(job_id)
    check(job["job"]["status"] == "succeeded" and len(job["attempts"]) == 1, "an outage of the account service is waited out", failures(job))
    refused = [e for e in calls(journal()[before:], "/v1/credentials/token") if e["status"] == 503]
    lasted = refused[-1]["at"] - refused[0]["at"] if refused else 0
    check(lasted > 60, "the sync kept asking during the two-minute outage", lasted)
    check(gmail_count("gmail_outage") == "400|400", "all 400 messages arrive once", gmail_count("gmail_outage"))
    all_attempts_end(GMAIL_ACCOUNT)


def lose_account(airbyte, name, status):
    """Takes the account away in the middle of a sync, and returns how the sync failed."""
    connection = airbyte.connection(f"gmail_{name}", gmail_source(airbyte, f"gmail {name}"), ["messages_details"])
    before = len(journal())
    job_id = airbyte.start(connection)
    try:
        wait_for_reading(airbyte, job_id, before)
        fixture("/test/bindings", {"binding_id": GMAIL_ACCOUNT, "status": status})
        job = airbyte.wait(job_id)
    finally:
        fixture("/test/bindings", {"binding_id": GMAIL_ACCOUNT, "status": "active"})
    check(job["job"]["status"] == "failed" and len(job["attempts"]) == 1, "the sync stops without trying again", job["job"]["status"])
    found = [f for f in failures(job) if f["failureOrigin"] == "source" and f["failureType"] == "config_error"]
    all_attempts_end(GMAIL_ACCOUNT)
    return found


def disconnected(airbyte):
    found = lose_account(airbyte, "disconnected", "disconnected")
    check(any("Reconnect the account" in f["externalMessage"] for f in found), "it says to reconnect the account", json.dumps(found)[:2000])


def revoked(airbyte):
    # The provider refuses the current token at once, and the account service then refuses a new one.
    found = lose_account(airbyte, "revoked", "revoked")
    check(any("Reconnect the account" in f["externalMessage"] for f in found), "it says to reconnect the account", json.dumps(found)[:2000])


def secrets(_):
    """Looks for the fixture's secrets everywhere Airbyte keeps something."""
    known = ["fixture-postgres-password", "fixture-access-", "fixture-control"]
    dump = kubectl("-n", "airbyte", "exec", "airbyte-db-0", "--", "pg_dumpall", "-U", "airbyte")
    check("account:" + POSTGRES_ACCOUNT in dump, "the database dump covers sources")
    # Temporal keeps what its workflows were given as bytes, which a dump shows in hexadecimal.
    check(b"messages_details".hex() in dump, "the database dump covers workflows")
    logs = ""
    for pod in json.loads(kubectl("-n", "airbyte", "get", "pods", "-o", "json"))["items"]:
        with contextlib.suppress(subprocess.CalledProcessError):
            logs += kubectl("-n", "airbyte", "logs", pod["metadata"]["name"], "--all-containers")
    # The storage image has a shell and `cat`, but no `find`.
    read_all = "shopt -s globstar; for f in /storage/airbyte-bucket/**; do [ -f \"$f\" ] && cat \"$f\"; done; true"
    command = ["kubectl", "--kubeconfig", str(WORK / "kubeconfig"), "-n", "airbyte", "exec", "airbyte-minio-0", "--", "bash", "-c", read_all]
    stored = subprocess.run(command, capture_output=True, check=True).stdout.decode(errors="replace")
    check("Marking stream messages_details as RUNNING" in stored, "the search covers job logs", len(stored))
    for secret in known:
        for place, text in (("database", dump), ("service and pod logs", logs), ("job logs and outputs", stored)):
            check(secret not in text and secret.encode().hex() not in text, f"{secret} is not in the {place}")


@contextlib.contextmanager
def forward(namespace, service, port, health):
    """Forwards a free local port to a service, and gives its address once it is healthy."""
    command = ["kubectl", "--kubeconfig", str(WORK / "kubeconfig"), "-n", namespace, "port-forward", service, f":{port}"]
    process = subprocess.Popen(command, stdout=subprocess.PIPE, text=True)
    try:
        # The first line reads: Forwarding from 127.0.0.1:<port> -> <target port>
        address = "http://" + process.stdout.readline().removeprefix("Forwarding from ").split(" ")[0]
        for _ in range(60):
            with contextlib.suppress(OSError):
                if request(address + health, timeout=5)[0] == 200:
                    break
            time.sleep(1)
        yield address
    finally:
        process.terminate()


def main():
    global API, FIXTURE, EARLIER
    with (
        forward("airbyte", "svc/airbyte-airbyte-server-svc", 8001, "/api/v1/health") as API,
        forward("fixture", "svc/credential-fixture", 8600, "/health") as FIXTURE,
    ):
        EARLIER = set(fixture("/test/attempts")["attempts"])  # not opened by this run
        airbyte = Airbyte()
        stop = threading.Event()
        failures_seen = []
        def observing():
            try:
                observe_owner(stop, time.time() - 1)
            except BaseException as exc:
                failures_seen.append(exc)
        observer = threading.Thread(target=observing, daemon=True)
        observer.start()
        try:
            for name in SCENARIOS:
                print(name, flush=True)
                globals()[name](airbyte)
        finally:
            stop.set()
            observer.join()
        if failures_seen:
            raise RuntimeError("Test owner observer failed") from failures_seen[0]
    print("All passed.")


main()
