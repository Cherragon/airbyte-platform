# One-hour shared development qualification window

Status: prepared; not executed. No production deployment or merge.
Use the Platform branch `feature/airbyte-shared-infrastructure` (PR #27) and the
Infra baseline `docs/k8-infrastructure-floci-plan` with
[Infra PR #32](https://github.com/Cherragon/cherragon-infra/pull/32), which adds
the optional stores, buckets, identities and release checks for Airbyte. Use the
existing private EKS staging root (eu-west-2), native AWS object storage, shared
PostgreSQL/Redpanda and Resonate, and the operator-controlled plan, apply and
teardown procedure. Follow the
[staging Airbyte runbook](https://github.com/Cherragon/cherragon-infra/blob/claude/airbyte-shared-integration-50b995/cherragon/v1/kubernetes/environments/staging/AIRBYTE.md). Resolve the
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
   bootloader/Temporal helpers, and scoped on-demand connector pods. All
   Airbyte, Temporal and Resonate traffic goes through the site's PgBouncer, with
   a session pool for the bootloader. The owner decided this on 2 January 2027.
   There is no direct fallback.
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

Recorded on 2 January 2027, before any AWS plan:

- The staging account held no cluster, instance, volume, NAT gateway, address,
  load balancer or bucket, except the Terraform state bucket and its key.
- The Infra release checker accepted a render of this chart with the staging
  values. All containers in it meet the `restricted` Pod Security level.
- The chart's own Temporal 1.30.8 setup ran twice on a disposable PostgreSQL 19
  with verified TLS and only the Temporal login. The server then started
  workflows. With the staging pool sizes it held 20 connections.

The image workflow has not published a qualification build yet. A full install,
connector jobs and every AWS check are still open.
