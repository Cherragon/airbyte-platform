# Native connection retirement — prevent stale reactivation

**Status:** Deferred Platform defect; not implemented.  
**Recorded:** 2026-12-29.  
**Owner:** Airbyte Platform — native connection lifecycle and persistence.  
**Sequencing:** Track independently of integration development. Resolve and verify before relying on permanent retirement guarantees in deployment. This note does not authorize a build, deployment, merge of feature code, or a broader lifecycle redesign.

## Defect

A permanently deleted/retired native connection is represented by `StandardSync.Status.DEPRECATED`. An earlier connection update that read the row before deprecation can subsequently persist a stale non-deprecated status. A status readback at retirement time is not a durable fence against a delayed write.

This is a source-level concurrency finding, not a reproduced production incident.

Reviewed Platform revision: [0806e537a909aae240eb276e1a310d35ce521d57](https://github.com/Cherragon/airbyte-platform/commit/0806e537a909aae240eb276e1a310d35ce521d57).

Relevant native owners:

- [ConnectionHelper.kt — deleteConnection](https://github.com/Cherragon/airbyte-platform/blob/0806e537a909aae240eb276e1a310d35ce521d57/airbyte-commons-server/src/main/kotlin/io/airbyte/commons/server/converters/ConnectionHelper.kt#L35-L54) marks the connection deprecated.
- [ConnectionsHandler.kt — deleteConnection](https://github.com/Cherragon/airbyte-platform/blob/0806e537a909aae240eb276e1a310d35ce521d57/airbyte-commons-server/src/main/kotlin/io/airbyte/commons/server/handlers/ConnectionsHandler.kt#L1436-L1443) invokes native deletion and workflow termination.
- [ConnectionServiceJooqImpl.kt — updateConnectionStatus](https://github.com/Cherragon/airbyte-platform/blob/0806e537a909aae240eb276e1a310d35ce521d57/airbyte-data/src/main/kotlin/io/airbyte/data/services/impls/jooq/ConnectionServiceJooqImpl.kt#L243-L261) and [writeStandardSync](https://github.com/Cherragon/airbyte-platform/blob/0806e537a909aae240eb276e1a310d35ce521d57/airbyte-data/src/main/kotlin/io/airbyte/data/services/impls/jooq/ConnectionServiceJooqImpl.kt#L1874-L1915) persist status without an irreversible deprecated-state transition guard.

## Expected behavior

- `ACTIVE` and `INACTIVE` remain normal reversible enable/pause states.
- Permanent native deletion/retirement establishes `DEPRECATED` as a terminal state. Any stale or concurrent update attempting to move away from it is rejected atomically at the write boundary.
- Native retirement acknowledges applicable job cancellation/fencing; repeated retirement is safe and cannot revive execution.
- An existing-connection update must not recreate a physically removed connection. Preserve historical job/state evidence and ordinary create behavior.
- No caller-side distributed lock, revision protocol, extra service, credential lookup or per-job callback is required.

## Recommended implementation and verification

Reuse the existing native deletion/status persistence boundary. Enforce the terminal transition atomically across full connection writes, direct status writes and other applicable native writers; use existing native conflict/not-found behavior. Reuse native cancellation confirmation where applicable. A generic connection revision API is not required merely to make irreversible retirement safe.

Add focused repository/handler tests for a delayed activation interleaved with deprecation, stale full-configuration and direct status writes, repeat retirement and cancellation acknowledgement. Prove that temporary inactive-to-active transitions and ordinary native creation still work. Check update-after-delete cannot recreate the connection. Use existing fixtures and a real database interleaving test where needed.

**Integration disposition:** A consuming service should invoke the existing native lifecycle API for the intended operation and retain its ordinary failure handling. This separate Platform guarantee is not a reason to introduce a second lifecycle authority in the consuming service. Do not claim the deployment guarantee has been established until the Platform fix is validated.
