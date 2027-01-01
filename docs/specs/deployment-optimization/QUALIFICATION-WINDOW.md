# One-hour shared development qualification window

Status: prepared; not executed. No production deployment or merge.
Use the feature branches `feature/airbyte-shared-infrastructure` in Platform
(PR #27) and Infra (PR #30). Infra source at
`d2634f0d50cbf3b1e9c0b34000c4e2bd88c876c2` incorporates the owner-selected
AWS/Floci baseline `docs/k8-infrastructure-floci-plan` at
`2c80b55de256bfb97eab2420f34707584f85a1e0`. Use its existing private EKS staging
root (eu-west-2), native AWS object storage, shared PostgreSQL/Redpanda and
Resonate, and operator-controlled plan/apply/teardown procedure. The owner
reports prior AWS exercise and teardown; no independent live rerun is recorded.
Complete the [Infra integration plan](https://github.com/Cherragon/cherragon-infra/blob/d2634f0d50cbf3b1e9c0b34000c4e2bd88c876c2/docs/plans/kubernetes-infrastructure/06-airbyte-shared-infrastructure.md),
including staging enrollment, native S3/identity, Floci local profile and
approved release installer compatibility, before cloud apply. Resolve the
actual authorized non-production account, network, exact plan, Kubernetes
context, state, approval and cost ceiling before apply.
Do not modify the active Mac installation or create substitute production state.

## Before starting the paid window

1. Resolve the exact feature head, approved build dependencies, site-specific
   Account/Contexts runtime overlays and fixture IDs. Run the existing
   `Cherragon images` workflow manually on the feature branch with
   `qualification_candidate=true`. This explicit dispatch must pass the
   packaged chart regression suite and focused Kotlin storage and launcher
   tests, then build/publish the immutable `qualification-<sha>-<run>.<attempt>`
   images. The workflow retains the tested chart, its SHA-256, source SHA,
   tag and image metadata as a seven-day artifact. Do not use a stock image
   in place of modified Kotlin. No production artifact promotion.
2. Inspect the existing AWS plan, decide the smallest *measured/fit-tested*
   staging capacity and private access route, and record a bounded budget
   that includes provisioning and teardown, not only one hour of Ready time.
   Identify all billable resources; confirm an independently enforced expiry
   or authorized teardown path. Keep persistent shared stores and unrelated
   existing services outside the temporary destruction boundary. Do not
   blindly destroy the existing shared environment or its Terraform state.
3. Prepare fixtures and commands before starting compute. Select private
   PostgreSQL (Airbyte, Temporal and Resonate logical stores/roles), shared
   object storage, Resonate and the seven warm Airbyte deployments, native
   bootloader/Temporal helpers, and scoped on-demand connector pods. Add
   PgBouncer only if the existing site has it and its route is qualified;
   direct DB routes remain the fallback for schema migrations/Temporal.
   Other dependencies needed for a test must be reachable and authorized.
   Without Account and Contexts, native synthetic ingestion can be exercised
   but end-to-end Cherragon settlement cannot be claimed.

## One hour of usable cluster time

Time starts when the temporary environment is healthy/readable, not at the
beginning of the AWS apply. The total billable duration must still be bounded
by the approved cost ceiling and independent teardown deadline. If preflight
or readiness fails, stop rather than repeatedly extend the window.

| Target interval | Evidence |
|---|---|
| 0–10 min | Capture exact context/release/chart/image IDs, private routes, warm service and Resonate health. Verify external DB and object storage bindings, no new bundled PostgreSQL/MinIO, role and namespace isolation. |
| 10–25 min | Run native connector spec/check/discover and a small incremental sync on test-owned inputs; verify logs/checkpoints/output, data-plane auth and Resonate test-owned execution. |
| 25–45 min | Repeat incremental sync across restart or authorized schedule, capture resource and connection metrics, verify failure/retry/cancel cleanup, storage and credential denial checks. |
| 45–55 min | Resolve source defects that can be tested without extending the window; collect final receipts, job state, resource allocation and billable inventory. |
| 55–60 min | Stop new work, drain or explicitly reconcile fixture jobs, export sanitized evidence and initiate teardown of temporary resources only. |

This is an initial qualification smoke and implementation-unblocking session,
not the full ABR qualification. The 24-hour five-minute schedule, measured
right-sizing and cost comparison, full recovery matrix and Contexts/Account
integration still require their specified evidence. Do not claim G1–G5 from
this window alone. If a test fails, record it and continue coding offline;
schedule another bounded window only when needed.

At expiry verify temporary nodes/control plane, load balancers, NAT, public
IPs and disposable volumes are gone or billed only for an explicitly approved
retained purpose. Confirm existing shared databases/buckets and other
installations remain intact. Export sanitized receipts before cleanup. No
credentials, token values or customer data in logs or artifacts.

## Evidence of preparing this window

The feature-branch image workflow was amended to permit explicit manual
qualification publication, retaining normal main-only release publication.
YAML structure and shell block syntax passed local parsing; the amended
workflow, Gradle, Helm, AWS plan and cluster have not been executed here.
AWS IaC source is now identified in the owner-selected Infra branch. AWS CLI,
Terraform, Helm, kubectl, Docker and authorized AWS credentials were not
available in this workspace. A deployment-capable authorized
environment is the remaining operator handoff.
