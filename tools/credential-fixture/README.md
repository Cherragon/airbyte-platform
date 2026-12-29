# Credential qualification and fixture tooling

`e2e/inventory.py` measures the small fixture catalogue using persisted connector specifications and published artifacts. Its default output is a candidate inventory for review. `--runtime-only` emits a runtime bootstrap file with zero approved connectors. `--approve-fixture` explicitly generates an approved inventory for the isolated fixture. The joint fixture uses the real Account workload RPC and data listener.

The Python CDK qualifier emits a typed version 1 JSON candidate with `status: "candidate"`, `profile`, `connector`, optional `runtime`, `evidence`, and `selectors`. Profile hashes include typed defaults and canonically ordered object keys. Approval IDs use the profile ID followed by the first 12 hex characters of the canonical connector payload digest, omitting `approvalId` and absent or empty optional runtime fields. The CDK and Platform share the [golden vectors](../../airbyte-domain/services/src/test/resources/credentials/cq-version-1-golden.json).

Validate one candidate without registering or activating it:

```bash
./gradlew :oss:airbyte-domain:services:validateCredentialCandidate \
  -PcredentialCandidateFile=/path/to/candidate.json \
  -PcredentialRuntimeInventory=/path/to/operator-approved-runtime.json
```

Renewable candidates require the independently approved runtime inventory at validation. The complete runtime repository, version, release ID and OCI digest must match that inventory. A runtime-only approved inventory is sufficient for this check. Material candidates can omit the runtime inventory. Operator-approved activation uses the existing runtime inventory. A version 1 approved inventory has `schemaVersion: 1` and `status: "approved"`; unversioned deployed inventories remain readable. Candidate artifacts are rejected at activation. Review fixture and provider evidence before copying exact connector and runtime entries into the approved inventory and supplying the matching profiles. Keep the previous approved file for rollback.

## Exact runtime approval (descriptor v2)

Use `CREDENTIAL_AUTHORITY_RUNTIME_INVENTORY_FILE` for a bounded JSON file or the legacy `CREDENTIAL_AUTHORITY_RUNTIME_INVENTORY` for inline JSON. Configure one input. The document has two lists:

* `releases`: `releaseId`, `major`, `version` (plain CDK semver), `repository`
  (explicit registry), `digest` (OCI manifest digest).
* `connectors`: `approvalId`, `definitionId`, `sourceImage` (upstream repo:tag),
  `sourceDigest`, `specSha256` (canonical JSON of persisted ConnectorSpecification),
  `profileId`, `profileSha256` (canonical JSON of the typed CredentialProfile, including defaults, as computed by ManagedRuntimeInventory.digest). For a renewable profile also provide `runtimeReleaseId`,
  `manifestSha256` (SHA-256 of the actual published manifest bytes), and
  `authenticators` (a mapping from resolved JSON Pointer to the authenticator type).
  Material profiles must not select a shared runtime.

Unknown members are refused. Connectors from the Connector Builder cannot be approved, so they cannot use a connected account.

IDs cannot be reused for altered artifacts or changed credential profiles. All managed workload selections also pin the database-owned source configuration revision and resolved secret coordinates; a changed configuration requires a new owner-provisioned source. Remove/change approvals to refuse old queued
work, then enqueue new work explicitly. The upstream default-by-major records are not
modified by this inventory. Standard connectors continue to use the existing path.
The isolated proof installs `<work-dir>/inventory.json`, which `e2e/inventory.py` measures.
The installer checks its loaded runtime's digest against that inventory; source and
runtime manifest digests must be measured rather than invented.

The platform and CDK agree on a private JSON attempt file, version 2, for token jobs.
`scope` holds operation (CHECK/DISCOVER/READ), workload_id, airbyte_workspace_id,
source_id (required for every operation), definition_id, definition_version_id,
runtime_release_id, runtime_version, manifest_sha256, credential_ref, authenticators, mode ("delegated_token"), and admission (operation_id, connection_id, attempt_id, tenant_id, workspace_id).
`oauth` holds the single-attempt data endpoint, tenant/workspace/attempt IDs,
short-lived capability, expiry and optional CA path. No capability appears in the
queued selection. The CDK will not infer permission from a config placeholder.
Selected branches use the resolved leaf JSON Pointer, including `/authenticator/authenticators/<option>`, and the matching concrete type. The profile digest pins the selector value, and each requester approves one leaf. Custom and dynamic components, unqualified auth bindings, session
query/body injection, API-key query/body injection, single-use updater and client
credential/profile assertion grants are not qualified for the shared token adapter.
Approved simple bearer and header API-key/session forms preserve header formatting.
Audit each approved profile's destination/config fields; an inventory entry alone is
not a connector qualification or production approval.
