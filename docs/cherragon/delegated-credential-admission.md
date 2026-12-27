# Delegated credential admission (stacked correction)

The source owner, not Airbyte, authorizes use of externally held credentials.
The platform uses the existing source-create `credentialBindings` (bindingId,
profile) and original published definition. No source manifest is modified.
The credential authority issues data-plane access for the exact workload. Airbyte
does not list accounts, authorize a workspace, open individual grants, or settle
delegated attempts. The owner observes actual workload outcomes and settles.
The existing independent authority, workspace mapping and settlement tables
are retained strictly for the explicitly selected **fixture** test mode.

## Source creation

Use the existing internal source create API, with the following example
(non-secret illustrative parameters; the actual connector spec applies).

```json
{
  "name": "database",
  "workspaceId": "11111111-1111-4111-8111-111111111111",
  "sourceDefinitionId": "decd338e-5647-4c0b-adf4-da0e75f5a750",
  "connectionConfiguration": {
    "host": "db.example",
    "port": 5432,
    "username": "reader",
    "database": "app",
    "__credential_admission": {
      "tenant_id": "22222222-2222-4222-8222-222222222222",
      "workspace_id": "33333333-3333-4333-8333-333333333333",
      "connection_id": "44444444-4444-4444-8444-444444444444",
      "definition_id": "decd338e-5647-4c0b-adf4-da0e75f5a750",
      "groups": {
        "login": "55555555-5555-4555-8555-555555555555"
      }
    }
  },
  "credentialBindings": [
    {"bindingId": "55555555-5555-4555-8555-555555555555", "profile": "postgres.login"}
  ]
}
```

The correlation object is reserved platform metadata, not a connector
configuration field or a grant. All UUIDs are canonical, nonzero; group
names are 1–64 ASCII alphanumeric/underscore characters and binding IDs
are unique. Platform fills stored reference coordinates from approved profiles
and captures public material identity checks (e.g. username).
Never supply `expected_material` populated from a caller; the platform
derives it. These fields must be independently verified by the connection
owner against its authorized configuration and actual saved workload. The
root metadata is removed from the connector specification validation and
connector input, not the persisted workload or job selection. A delegated
source cannot be edited/rebound in place: provision another authorized
source. Use persisted source ID for CHECK and DISCOVER. The owner approves
the original release and its profile; perform CHECK/DISCOVER/READ through
its existing dispatch and settlement lifecycle.

## Control and data endpoints

Set `CREDENTIAL_AUTHORITY_ENABLED=true`, `CREDENTIAL_AUTHORITY_ADAPTER=delegated`,
`CREDENTIAL_AUTHORITY_CONTROL_URL` to the complete owner admission URL and
`CREDENTIAL_AUTHORITY_CONTROL_TOKEN` to its existing machine token.
Configure existing control CA file, data URL and CA file, and exact runtime
inventory. Do not configure workspace mappings or independent installation
and lease parameters in this mode. Explicit fixture mode retains the prior
test contract. Ordinary unmanaged connectors remain unchanged.

The trusted init produces per-group 32-byte random secrets and sends hexadecimal
SHA-256 of raw bytes to the existing workload API; the server verifies actual stored job
and persisted source, exact profile fields, approved source/version/manifest,
configuration revision, and sends a **single** POST to the configured owner:

```text
workload_ref, operation (check/discover/read), connection_id, definition_id,
groups: {group: [32 unsigned SHA-256 bytes]},
runtime_evidence: {
  version: 1, source_id, definition_version_id, source_image,
  runtime_image, runtime_release_id, runtime_version, spec_sha256,
  manifest_sha256, profile_revisions, approvals, authenticators
}
```

The copied manifest is hashed as original raw bytes in the trusted init
(read-only code volume); the platform compares that hash before admission.
For stock sources runtime/manifest fields are absent/null. The owner must
check this new evidence against its own approved release and actual workload;
a supplied correlation or digest does not confer permission. This versioned
evidence is not the old adapted manifest's canonical JSON hash.

Response: `operation_id` (the actual workload auto ID), `expires_at`
(authoritative offset timestamp), and `groups` — the exact requested groups,
each with `attempt_id`, `tenant_id`, `workspace_id`. Refuse mismatched,
duplicate, incomplete, expired or wrong-scope receipts. HTTP 4xx denials are
terminal; uncertain/5xx responses retried by the existing workload client
with the exact same request. Init process restart loses its secret and
cannot change a prior admission's digest; the owner must fail closed and
relaunch a new authorized workload. No durable launch secrets.

No data credential traverses the control endpoint. The existing resolve/token
data endpoints remain unchanged and use the admitted attempt UUID and encoded
secret. The token runtime descriptor is v2 with `mode: delegated_token` and
an `admission` object containing operation_id, connection_id, attempt_id,
tenant_id and workspace_id in scope. The CDK checks it against the OAuth
identity before acquisition. The previous `token` fixture descriptor is
supported. No provider-refresh fallback. The admitted expiry, not an
Airbyte-chosen lease, bounds acquisition and renewal. No delegated attempt
is stored or independently ended by Airbyte.

## Integration boundary and acceptance

The owner adapter must project existing credential groups into the reserved
metadata, recognize original-release evidence at the existing admission endpoint
and verify the actual configuration (including public fields against its approved
connection and derived material checks). The existing authority and settlement
contract do not change. Until that compatibility is implemented, an unchanged
owner endpoint that rejects unknown evidence fields will deny managed workloads;
do not bypass it or mark integration verified. The new profile fields change
profile fingerprints: regenerate the exact inventory before local proof.

Tests here exercise the delegated batch, scope and groups, observed manifest,
reference-only creation and data-plane descriptor. Real integration must
exercise owner attachment/admission, direct data acquisition, exact owner
settlement/landing and the denial/retry cases. No production rollout implied.
