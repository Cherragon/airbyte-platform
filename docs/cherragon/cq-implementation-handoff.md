> **Superseded where inconsistent:** implementation now follows [the revision 3 coordinated handoff](airbyte-integration-simplification/ABS-02-P-airbyte-platform-implementer.md). Retain the qualification goals and backlog; do not retain Contexts-mediated credential admission. Historical text below is preserved for traceability.

# CQ-P — Qualification artifact admission and catalogue scale (implementation handoff)

Status: authorized first independent feature workstream. Read [the CQ backlog](../backlog/connector-qualification.md). Coordinate with the Python CDK CQ-C implementer on `feat/connector-qualification`.

## Non-negotiable boundaries

- Begin from the merged release baselines: Platform `754d83379d09fe4e5b95ae1029929f772b2ef24d`, CDK `e24cfb2a21efc1c39109bcfa72cb8513660d5704` (published runtime 7.53.100). Keep this work separate from the installed release and existing deployment PRs.
- Reuse the delegated Contexts admission and Account credential-resolution contract. Do not add independent Airbyte workspace grants, credential selection, provisioning, or duplicate authorization. Contexts search/retrieval is a separate track; no Contexts or Account code change is in scope.
- Retain upstream source images; run eligible renewable declarative sources on the existing shared CDK runtime. No mass source forks, connector rebuilds, broadening auth restrictions, or automatic activation of candidate credentials.
- Static inspection, fixture qualification, real-provider qualification and owner approval are different evidence states. Missing or ambiguous evidence must be explicit; preserve ordinary unmanaged execution. No customer credentials or secrets in artifacts, tests, or logs.
- Work on implementation and focused tests only. No full platform/container builds, publishing, deployment or customer-provider access. Live qualification on a candidate release is a later separate gate. Submit a PR with code/test evidence and remaining gaps; do not merge or publish independently.

## Work

1. CQ-04: derive shared versioned artifact contract and canonical typed validation from current `CredentialProfile`, `CredentialProfileCatalogue`, `ManagedRuntimeInventory`, `ManagedConnectorRelease` and actual fixture/code. Reuse exact identity and digest semantics; publish shared JSON/schema and golden vectors incl. default values, field ordering, malformed or changed mapping. Python generator must produce matching artifacts. No second identity/authorization model.
2. CQ-06: implement bounded file-backed qualification inventory suitable for hundreds of source releases and multiple auth options. Preserve existing inline/config compatibility, reject conflicting inputs, verify joint profile/inventory revision and fail closed on partial or cross-release activation. Support distinct candidate and approved evidence explicitly. Do not place massive catalogue in env strings or query provider APIs on the launch hot path.
3. CQ-07: explicit operator-approved import/activation preserving immutable exact connector/runtime/release bindings and per-attempt semantics. Stale/mismatched image, digest, specification, manifest, profile ID/hash or authenticator path must reject. Candidate or failed upgrades cannot displace the last approved release. Verify queued/running workload selection remains bound across update, retry and rollback; don't silently widen support or select a different runtime.
4. CQ-08: deterministic validator/CI and release diffs, diagnostics/coverage and exceptions using digest-pinned artifacts. Existing `tools/credential-fixture/e2e/inventory.py` is a starting seam; inspect latest behavior and reuse rather than creating another inconsistent qualification format. Ensure approvals and catalogue data are consumable independently of binary releases. Keep unmanaged execution unchanged.

## Acceptance

- A full-catalogue-size fixture loads within deliberate bounds; exact profile/inventory hash vectors agree with Python.
- Native, renewable declarative, multi-auth choices, no-auth, unsupported and malformed cases enforce distinct outcomes. No silent managed activation or fallback.
- Candidate, stale, cross-release, re-used approval ID, missing/mismatched artifacts, failed activation and rollback tests preserve previous approvals. Queued and in-flight workload identity remains exact. No credential secrets are persisted or logged by tooling.
- Document artifact formats, scoped commands, operational limits, diagnostics, actual test evidence and blocked cases. Leave deployment and activation of real credentials for the next approval gate.
