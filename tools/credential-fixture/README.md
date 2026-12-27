# Credential fixture

`fixture.py` is a stand-in for the connection owner’s batch admission, the account data endpoints, and the parts of Gmail that the Gmail
connector uses. It holds made-up accounts (`bindings.example.json`), hands out short-lived access and
records each call, so tests can check what Airbyte did. It is for local use only.

```bash
python3 tools/credential-fixture/test_fixture.py
```

## Proving it through Airbyte

`e2e/` runs a separate Airbyte in its own kind cluster, with the fixture emulating the owner and Account. The proof registers each authorized
connection with its persisted source, independently observes actual workload identity and pinned
release evidence from the test database, and settles on terminal status. Airbyte cannot open or end
individual attempts. The fixture-only control endpoints must never be deployed.

1. Build the service images and tag each one `airbyte/<service>:credentials-e2e`
   (`./gradlew :oss:airbyte-<service>:dockerCopyDistribution`, then
   `docker build -f airbyte-<service>/Dockerfile airbyte-<service>/build/airbyte/docker`).
2. Build the shared runtime from the Python CDK's `Dockerfile` and tag it
   `cherragon/source-declarative-manifest:managed-local-4`, or name another tag in `RUNTIME_IMAGE`.
   Connectors keep their published images. A source that renews tokens runs its own manifest on this one.
3. Start it. The first install approves only the runtime, because Airbyte has no specifications to measure yet:

```bash
tools/credential-fixture/e2e/up.sh <work-dir>
```

4. Select the connector releases, measure and approve them, and install again with those approvals:

```bash
python3 tools/credential-fixture/e2e/prove.py <work-dir> versions
```

```bash
python3 tools/credential-fixture/e2e/inventory.py <work-dir>
```

```bash
tools/credential-fixture/e2e/up.sh <work-dir> install
```

5. Select the releases again, because each install puts a connector that no source uses yet back on Airbyte's
   default release, and then run the scenarios:

```bash
python3 tools/credential-fixture/e2e/prove.py <work-dir> versions
```

```bash
python3 tools/credential-fixture/e2e/prove.py <work-dir>
```

Gmail runs as release 0.0.52 with the `gmail.token.top-level` profile. Later releases choose their login with a
`SelectiveAuthenticator`, and the shared runtime does not accept those.

`up.sh` describes how to remove everything again.

## Exact runtime approval (descriptor v2)

Managed connectors no longer use a global `CREDENTIAL_AUTHORITY_RUNTIME_IMAGE`. Set
`CREDENTIAL_AUTHORITY_RUNTIME_INVENTORY` to a JSON document with three lists:

* `releases`: `releaseId`, `major`, `version` (plain CDK semver), `repository`
  (explicit registry), `digest` (OCI manifest digest).
* `connectors`: `approvalId`, `definitionId`, `sourceImage` (upstream repo:tag),
  `sourceDigest`, `specSha256` (canonical JSON of persisted ConnectorSpecification),
  `profileId`, `profileSha256` (canonical JSON of the typed CredentialProfile, including defaults, as computed by ManagedRuntimeInventory.digest). For a renewable profile also provide `runtimeReleaseId`,
  `manifestSha256` (SHA-256 of the actual published manifest bytes), and
  `authenticators` (a mapping from resolved JSON Pointer to the authenticator type).
  Material and fixed-token profiles must not select a shared runtime.
* `builder`: `approvalId`, `workspaceId`, `projectId`, `manifestSha256` (canonical
  manifest JSON), `specSha256`, `runtimeReleaseId`. An approved Builder definition is
  immutable; publish a new approved definition for rotation. Managed Builder test-read
  and connected-account use are refused until a separately qualified Manifest Server
  and explicit admission exist.

IDs cannot be reused for altered artifacts or changed credential profiles. All managed workload selections also pin the database-owned source configuration revision and resolved secret coordinates; a changed configuration requires a new owner-provisioned source. The unscoped Builder base-image endpoint only returns the ordinary upstream base. To request an approved managed base, supply workspaceId, builderProjectId and the same pre-injection spec used for publication. Remove/change approvals to refuse old queued
work, then enqueue new work explicitly. The upstream default-by-major records are not
modified by this inventory. Standard connectors continue to use the existing path.
The isolated proof installs `<work-dir>/inventory.json`, which `e2e/inventory.py` measures.
Name another file in `CREDENTIAL_AUTHORITY_RUNTIME_INVENTORY_FILE` to use that instead.
The installer checks its loaded runtime's digest against that inventory; source and
runtime manifest digests must be measured rather than invented. Previous standalone fixture proofs are not evidence for the delegated contract; rerun the adapted proof.

The platform and CDK agree on a private JSON attempt file, version 2, for token jobs.
`scope` holds operation (CHECK/DISCOVER/READ), workload_id, airbyte_workspace_id,
source_id (required for every operation), definition_id, definition_version_id,
runtime_release_id, runtime_version, manifest_sha256, credential_ref, authenticators, mode ("delegated_token"), and admission (operation_id, connection_id, attempt_id, tenant_id, workspace_id).
`oauth` holds the single-attempt data endpoint, tenant/workspace/attempt IDs,
short-lived capability, expiry and optional CA path. No capability appears in the
queued selection. The CDK will not infer permission from a config placeholder.
Custom/dynamic components, selective/compound/unqualified auth bindings, session
query/body injection, API-key query/body injection, single-use updater and client
credential/profile assertion grants are not qualified for the shared token adapter.
Approved simple bearer and header API-key/session forms preserve header formatting.
Audit each approved profile's destination/config fields; an inventory entry alone is
not a connector qualification or production approval.
