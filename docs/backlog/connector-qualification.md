# CQ — Automated connector qualification: platform catalogue and release admission

**Status:** Deferred backlog — not started.  
**Start gate:** Both current managed-credential and shared-runtime implementations have passed the agreed compilation, image build, regression and isolated combined execution checks and have been accepted by the owner. Use accepted descendant revisions, not necessarily the correction commits linked below.  
**Sequencing:** This note does not change the existing roadmap, authorize immediate implementation, block separately planned quota-management work or authorize deployment/publication/customer data access.

Starting review references: [Platform correction](https://github.com/Cherragon/airbyte-platform/commit/d7a4f972bd06462704a93fcbeaaebbcfafcd1c7e); [CDK correction](https://github.com/Cherragon/airbyte-python-cdk/commit/cef28efd074269e395a25db9293da268ed2faf5f).

## Goal and operating model

Automate qualification and profile generation across the entire Airbyte source catalogue, including each authentication option on each eligible connector release. Retain upstream source images and avoid individual source forks/builds wherever possible.

- Native/material credentials: execute the approved original upstream image.
- Supported declarative renewable credentials: extract the original manifest and execute it on the pinned Cherragon shared runtime.
- No-auth/unmanaged: preserve ordinary Airbyte behavior.
- Ambiguous, incompatible or unsupported authentication: explicit exception; no silent managed admission; preserve ordinary typed logins.

This is a development/CI pipeline and deployment-owned artifact catalogue, not a long-running Context service. Static inspection is not execution qualification, and fixture qualification is not universal real-provider/production proof. No customer credentials in inspection, profiles, inventory, fixtures or reports. Preserve existing managed runtime restrictions and separate integration, security, licensing and production release gates.

Companion: [Python CDK qualification backlog](https://github.com/Cherragon/airbyte-python-cdk/blob/docs/connector-qualification-backlog/docs/backlog/connector-qualification.md).

## Responsibilities

CDK owns discovery, manifest resolution, authentication classification, candidate profile generation and qualification evidence. Platform owns authoritative profile/inventory format, validation, activation, release fencing and runtime selection.

| Task | Platform deliverable |
| --- | --- |
| CQ-04 | Version profile contract and cross-repo validation tooling; define stable mapping IDs and canonical fingerprints. |
| CQ-06 | Consume matching immutable profile and runtime-inventory artifacts at catalogue scale; add file-backed inventory. |
| CQ-07 | Validate release changes and explicitly activate qualified/approved revisions; retain previous releases on failed upgrades. |
| CQ-08 | Provide import, validation, release-diff diagnostics, coverage and exception reporting. |

## Implementation notes

1. Reuse `CredentialProfileCatalogue`, `CredentialProfile`, `ManagedRuntimeInventory` and `ManagedConnectorRelease`. Platform typed canonical JSON digest is authoritative, including defaults; do not create a second incompatible hash representation. Agree artifact schema, version and fixtures with CDK before coding.
2. Existing `CREDENTIAL_AUTHORITY_PROFILES_FILE` accepts profile files, whereas `CREDENTIAL_AUTHORITY_RUNTIME_INVENTORY` currently carries inline JSON. Add bounded, versioned file-based inventory input for hundreds of sources and multiple auth options. Keep compatibility; reject conflicting inputs. Bind profile and inventory to one release identity across server, scheduler, workload authority and other participating processes. Avoid partial activation and unbounded environment payloads.
3. Validate exact release identity and immutable approvals: definition ID, source image/digest, `specSha256`, `profileId`, `profileSha256`, runtime release ID/image/digest and, when needed, `manifestSha256` and resolved `authenticators` JSON Pointer/type mappings. Reject stale/mismatched artifacts, duplicate or reused approval IDs, missing/unsupported types and unauthorized substitution. Changed mappings require new exact approvals.
4. Distinguish candidate, compatible, fixture-qualified, provider-qualified, approved, rejected and superseded evidence; require explicit deployment-owned approval. Never auto-activate from static inspection; retain unmanaged behavior. Preserve queued-job configuration/release fencing, owner admission of each workload and in-flight semantics. Roll back to a known approved revision without silently changing a queued job.
5. Provide deterministic validation/CI commands, shared digest test vectors and human/machine-readable coverage and exceptions. Index/cache approvals by exact release and auth mode; no runtime upstream discovery call to select executable. Version profile/inventory independently of platform binary and shared runtime.
6. Initial release convention from the fork plan: private GHCR, one shared source-declarative-manifest runtime candidate; optional Manifest Server only when qualified. Platform images follow release/dependency verification. No publication, source mirroring or per-source image build authorized here.

## Acceptance checklist

- [ ] Shared contract and canonical digest test vectors agree in both forks; generated CDK artifacts round-trip without hash changes.
- [ ] Full-catalogue-size inventory loads with bounds, no oversized environment string, consistent revision selection, clear validation errors and intact legacy handling.
- [ ] Material/native, renewable/declarative, multiple-auth-option, unsupported/custom and no-auth cases select intended original/shared execution path or explicitly refuse managed use; unmanaged behavior remains unchanged.
- [ ] Missing or changed digest/profile/spec/manifest, duplicate/reused approval ID, wrong runtime, mismatched artifacts and partial activation are rejected. Retry, in-flight lifecycle and rollback have regressions.
- [ ] Failed upgrades retain the previous approved release; approved additions require no per-connector platform code change or source rebuild.
- [ ] Coverage reports distinguish discovered, inspected, compatible, fixture-tested, provider-tested, approved and exception with exact release/auth option and evidence.
- [ ] Activation is explicit, reproducible and auditable; no credentials or customer material enter artifacts, logs or reports.

## Out of scope

No new Account or Context service; no changes to credential authority, managed Builder restrictions, quota management, direct-stream delivery, provider activation, external publication or production deployment. Unsupported authentication requiring runtime work becomes a separate evidence-backed task.
