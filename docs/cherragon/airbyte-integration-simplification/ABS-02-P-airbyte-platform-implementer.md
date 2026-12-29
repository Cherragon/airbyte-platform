# ABS-02-P / ABS-04-P — Airbyte Platform implementer handoff

Repository: `Cherragon/airbyte-platform`  
Suggested branch: `feat/independent-account-credentials`; coordinate with existing `feat/connector-qualification` work, do not duplicate CQ-P or overwrite its changes.  
Reviewed baseline: `754d83379d09fe4e5b95ae1029929f772b2ef24d`. Preserve any later approved changes.  
Controlling specification: **Cherragon — Airbyte integration simplification, revision 3**, §§3, 5–6, 8–9. The old CQ-P handoff's requirement to retain Context-mediated admission is superseded.

## Objective

Airbyte must behave as the standalone ingestion engine it already is. Contexts provisions source, destination, connection, credential references and native schedule or sync request. Airbyte performs CHECK/DISCOVER/READ, schedules, executes, retries, handles state and destination output, and reports completion without relying on Contexts for any credential admission or settlement. Airbyte authenticates independently to Account.

## Start here

- `airbyte-workload-api-server/src/main/kotlin/io/airbyte/workload/services/WorkloadCredentialService.kt`
- `airbyte-domain/services/src/main/kotlin/io/airbyte/domain/services/credentials/{CredentialAttemptService,CredentialBindingService,DelegatedCredentialAdmission}.kt`
- `airbyte-domain/models/src/main/kotlin/io/airbyte/domain/models/credentials/CredentialProfile.kt`
- Existing native workload launcher/init, native workload/job terminal and restart recovery paths, managed runtime inventory/approval, read-only job/workload API and completion notification.
- Existing CQ-P plan on `feat/connector-qualification`, `tools/credential-fixture/e2e/inventory.py`, profile catalogue and approval documentation.

## Implement

1. Replace the Context callback in `DelegatedCredentialAdmission` with a narrow direct Account client. Agree normal machine registration/auth, existing attempt request/receipt and existing scoped reference fields with Account implementer. Reuse its private machine RPC/control interface; runtime remains on existing private resolve/token listener. Do not introduce separate Airbyte human grants, Contexts machine impersonation, independent workspace provisioning or a credential picker.
2. Keep the existing persisted workload/source/config and release/profile/manifest/runtime checks in `CredentialAttemptService`/binding selection and native workload API. Resolve credential requests from the actual stored source and verified native workload, not arbitrary caller-provided refs/config. Authorize only actual required groups; enforce active native connection lifecycle for READ and support authorized provisional CHECK/DISCOVER. Account verifies exact attached-use authority, not Airbyte job definitions; Platform verifies its own execution input. Ordinary stock sources bypass managed logic.
3. Establish Account attempts directly at actual managed workload preparation. Keep existing static hydration and shared runtime credential file; verify returned attempt scope/expiry, typed material, JSON-object support, private TLS and nonsecret stored configuration. Coordinate file compatibility with CDK, changing/versioning its envelope only if necessary.
4. Own complete attempt lifecycle using existing native durable workload/attempt/result and recovery hooks. On success/failure/cancel/retry/supersession/launcher restart close or reconcile matching Account attempts. Persist minimal recoverable establishment/terminal intent and correlation before external side effects if current metadata is insufficient. Lost RPC responses replay exact identity/digest/expiry; new execution attempt uses fresh identity/secret. Fence late establishment after terminal state; handle partially established credential groups and terminal-during-open race. No Context callbacks, no duplicated job ledger, no new scheduler. Account outage uses bounded existing retry; pending settlement survives restart; no fallback to native auth.
5. Preserve native scheduling (including configured periodic jobs), CHECK/DISCOVER, sync submission, cancellation, status, retry, checkpoint, completion notifications and destination behavior. Ensure native disable stops new jobs/retries and cancels/fences applicable running work through native APIs; communicate actual state. Do not require a pre-existing Context ingestion-run identifier to launch a scheduled job. Keep actual completed job/delivery evidence available through existing read-only/status interfaces, not credentials admission receipts. Where old raw results are ambiguous across attempts, preserve fail-closed result evidence and test recoverability of delivered but unlanded output; do not gate checkpoint advancement on Contexts.
6. Keep existing managed source reference shape if possible. Current `CredentialBindingService.applyDelegated` rejects managed source reconfiguration. If migration requires changing old admission metadata, provide controlled, verified, idempotent metadata-only migration using existing trusted provisioning/migration mechanisms. Preserve exact source/connection/destination IDs, source config/auth branch, release, native schedule/state and landing path; no generic editing bypass or recreation. Invalid old mappings remain blocked for repair.
7. Complete existing CQ-P work with CDK: canonical typed candidate artifacts, exact release/image/spec/manifest/runtime/profile/selected auth paths, matching hash vectors, bounded catalogue inventory, candidate/approved distinction, explicit operator activation and rollback safety. Support selected auth options; no blanket enablement, no second inventory registry. Reuse existing CQ-P branch/backlog and fixture inspection tools. Do not implement ABF-17 distributed quota management, event-driven sync or native streaming in this PR.

## Acceptance tests

- Static and renewable managed sources complete CHECK/DISCOVER/READ using Account, including explicitly submitted and configured native scheduled jobs, with Context admission endpoint absent. Simulate Contexts unavailable after provisioning and prove delivery continues; completion has exact external job/connection identity.
- Normal unmanaged and no-auth sources unchanged; invalid stored config/scope/ref/host/profile/runtime/manifest and unauthorized job denied before material access. Account data-plane credential file lifecycle, typed JSON material and secrets isolation intact.
- Native cancellation/disable, killed launcher, restart, Account outage, lost open/settle response, partial credential group denial, terminal/open race, duplicate open and idempotent settlement; exact identities closed/replayed, no unbounded attempt. Verify retry executes fresh attempt and no previous stale launch can reopen access.
- Migration preserves IDs, native state and config; tampered metadata/credential or unknown associations blocked. Native output result/provenance and ordinary state/retry remain; document any genuine unlanded-output limitation rather than assert losslessness.
- Generated CQ candidate round-trip against CDK golden fixtures, changed digest/config/branch/stale candidate deny and prior approval retained; representative catalogue scale and ordinary runtime unchanged.

## Delivery

Start feature code immediately. Parallelize native lifecycle, Account client contract and CQ work as appropriate to your session. Run targeted compile/unit/integration suites, not repeated full builds/publishing/deployment or live-provider tests. Push PR(s) with exact revisions, changed shared contract/identity config, migration approach, actual test evidence, deletion map for old callback path and remaining blockers. No merge or deployment. Keep temporary compatibility only for coordinated cutover; end state has no Context credential callback.

## Revision 3 — exact submission API and code-level constraints

Use specification §§11–12.4 as the controlling code inventory. Keep current Config API `POST /api/v1/sources/create` and `SourceCredentialBinding {bindingId, profile}`; existing static `__credential_admission` metadata is retained on wire/disk only as static resource correlation to avoid source recreation. It carries tenant_id, workspace_id, connection_id, definition_id, groups. Platform stamps expected_material itself; strip private metadata before connector execution. No workload admission receipt or Context callback. `CredentialAdmissionContext.{read,validate,toNode}` becomes a source-correlation concept; existing source/secret masking and group checks stay. Airbyte independently establishes Account attempts using its own registered service identity.

Delete `DelegatedCredentialAdmission.admit` and callback HTTP config after cutover. Refactor `CredentialAttemptService.{open,admitDelegated,operationScope}` and `WorkloadCredentialService.open` to direct Account and native terminal/recovery hooks; retain `approvedProfile,sourceOf,verifySelection,sourceJob`, actual workload lookup and typed runtime file. Keep `CredentialBindingService.{applyBindings,applyDelegated,configurationForValidation}`, `SourceCredentialBindings.{apply,describe,configurationForValidation}`, `AccountCredentialReference/AccountCredentialReferences`, actual `JobInputService` native workload selection and `WorkloadCredentialHydrator.{valuesFor,open,materialValue,writeAttemptFile}`. Retire only Context callback semantics; compatible existing IDs and marker/ref storage should require no generic migration.

Contexts must be able to use:

- native POST `/api/v1/sources/check_connection` and `/api/v1/sources/discover_schema` with sourceId through ordinary SchedulerHandler methods;
- native POST `/api/public/v1/destinations`, `/api/v1/connections/create` with syncCatalog, initial inactive status, `/api/v1/connections/update` with active/inactive and native scheduleType/scheduleData; existing ConnectionsHandler status/state logic;
- native POST `/api/public/v1/jobs` {connectionId,jobType:"sync"}, GET exact job, native cancellation and native success/failure notifications. Configured schedules execute without a pre-existing Context run.
- Preserve native status/data/result inspection and exact callback format. No duplicate scheduler or aggregate custom submission endpoint.

The present native JobCreateRequest has no idempotency key in its body and Contexts ignores its local key at provider send; do not assert HTTP idempotency or attach arbitrary recent scheduled job to lost manual request. Coordinate existing native conflict/response-loss behavior; only add narrow native request correlation if independently necessary, not a new job engine. The specified initial contract visibly leaves ambiguous submission unconfirmed instead of guessing or duplicating jobs.

Use the function-level inventory in §12.4, trace actual native terminal/restart hooks rather than replacing JobsHandler/SchedulerHandler, and prove managed lifecycle works with Context admission endpoint absent. Do not rename/delete the stored correlation marker or reset sources for its own sake.

## Coordinated branch and controlling specification

Implement on `feat/independent-account-credentials` (starting commit `1dc4ee6b11fe9be37311fcb4575be2375e25f560`, preserving the prior CQ handoff). The earlier `feat/connector-qualification` branch is the historical starting point, not a competing implementation. The full cross-service [revision 3 specification](https://github.com/Cherragon/cherragon-contexts/blob/feat/airbyte-integration-simplification/docs/specs/airbyte-integration-simplification/cherragon-airbyte-integration-simplification-spec-and-plan.md) and [all coordinated handoffs](https://github.com/Cherragon/cherragon-contexts/blob/feat/airbyte-integration-simplification/docs/specs/airbyte-integration-simplification/README.md) are in the private Contexts repository for authorized Cherragon implementers. This public fork carries its own repository-specific handoff only. Follow revision 3 wherever the older CQ document mentions Context-mediated admission.
