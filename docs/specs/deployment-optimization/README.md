# Cherragon — Shared-infrastructure Airbyte deployment and elastic execution
**Document:** ABR-SPEC-01 · revision 0.1 · 1 January 2027  
**Status:** Draft for owner approval; deployment direction agreed, implementation details and release gates proposed.  
**Companions:** [PLAN.md](PLAN.md) (ABR-PLAN-01); existing ABF fork and runtime right-sizing specifications.  
**Scope:** Self-managed Airbyte installation in the Cherragon customer data plane. No production rollout, paid resource purchase or source-code change authorized by this document.

## 1. Decision

Airbyte is an ingestion engine deployed on the existing Cherragon Kubernetes infrastructure, not an independently provisioned infrastructure stack. It uses shared PostgreSQL, shared object storage, shared networking, secret delivery, telemetry and compute capacity. Its logical data, credentials, access controls and lifecycle remain isolated. Do not provision PostgreSQL or MinIO as Airbyte Helm-release dependencies; do not provision an Airbyte-specific Kubernetes cluster, load balancer, observability stack or database instance by default.

Maintain the minimum **qualified** warm Airbyte platform required to receive requests, schedule connections and recover work. Run connector workloads only on demand. Scale compute capacity, not entire Airbyte installations, in response to demand. A connection scheduled every five minutes must not require the control components to cold-start. Preserve existing process topology initially, consistent with Cherragon's resource right-sizing initiative.

Use configuration and existing native execution mechanisms first. Modify the fork only for concrete, demonstrated gaps with tests and an upstream compatibility analysis. A provider-specific infrastructure change is not a prerequisite: AWS-first deployment remains the current path, with future OVH/Hetzner portability.

### Goals
- Eliminate bundled persistent infrastructure and duplicate management overhead.
- Minimize the measured idle allocation of every remaining deployable component.
- Keep manual and authorized recurring syncs, checks, discovery, runtime qualification, credential admission and delivery working with bounded scheduling latency.
- Isolate Airbyte resource consumption from interactive Cherragon services and enforce predictable capacity ceilings.
- Quantify baseline, marginal ingestion cost and actual realizable cloud/bare-metal savings; no invented cost target or universal minimum footprint.

### Non-goals
No scheduler rewrite, replacement of Temporal with Resonate, connector protocol rewrite, new queue/database/cache, universal source event-driven sync, per-customer Airbyte deployment, new custom destination or activation of recurring sync beyond its separate approved lifecycle gates. No new credential custody scheme, change to connector admission, source ownership, checkpoints, landing evidence or Context publication semantics. No consolidation of JVM services merely to reduce Deployment count. No decision to migrate from AWS or purchase dedicated hardware.

## 2. Evidence and authority

Source-level inspection, not a rendered chart, benchmark or live deployment:
- [Airbyte platform fork, values.yaml at 7e9ce940](https://github.com/Cherragon/airbyte-platform/blob/7e9ce940f5cef1556c37ad8a1356fa43b1c013ee/charts/v2/airbyte/values.yaml): external database (139–172), storage (186–220), workload settings (global.workloads/global.jobs), component flags and resource settings, Temporal (1795–1946).
- [Temporal deployment template](https://github.com/Cherragon/airbyte-platform/blob/7e9ce940f5cef1556c37ad8a1356fa43b1c013ee/charts/v2/airbyte/templates/airbyte-temporal/deployment.yaml): autoSetup conditional schema init and namespace sidecar; schema tool defaults for primary/visibility databases; SKIP_DB_CREATE/SKIP_SCHEMA_SETUP; separate existing DB configuration. [Dynamic config](https://github.com/Cherragon/airbyte-platform/blob/7e9ce940f5cef1556c37ad8a1356fa43b1c013ee/charts/v2/airbyte/templates/airbyte-temporal/configmap.yaml) sets persistence QPS and connection-related settings; do not treat defaults as a safe share of Cherragon DB capacity.
- [Bootloader template](https://github.com/Cherragon/airbyte-platform/blob/7e9ce940f5cef1556c37ad8a1356fa43b1c013ee/charts/v2/airbyte/templates/airbyte-bootloader/pod.yaml): one-shot pre-install/pre-upgrade Pod, restartPolicy Never. [Chart metadata](https://github.com/Cherragon/airbyte-platform/blob/7e9ce940f5cef1556c37ad8a1356fa43b1c013ee/charts/v2/airbyte/Chart.yaml) is development metadata, not proof of installed product version.
- [JVM helper](https://github.com/Cherragon/airbyte-platform/blob/7e9ce940f5cef1556c37ad8a1356fa43b1c013ee/charts/v2/airbyte/templates/_helpers.tpl) applies default MaxRAMPercentage 75 and ExitOnOutOfMemoryError; additional JVM options need verification against actual cgroup limits and non-heap use.
- Infra default branch inspected: [shared Compose](https://github.com/Cherragon/cherragon-infra/blob/main/cherragon/v1/docker-compose.yml) (blob 88a6f53e115521f7f8cc03cf00f2799ea67138f3), [DB bootstrap](https://github.com/Cherragon/cherragon-infra/blob/main/cherragon/v1/postgres/initdb/01-create-service-dbs.sh) (blob 177b997540fafb154a357d2c68be8b3618337840). Shared local PostgreSQL 19 configuration and LocalStack S3 exist; bootstrap does not list Airbyte/Temporal databases. Production PostgreSQL version and actual cluster settings unverified.
- Existing Context installer historical reference: [scripts/airbyte](https://github.com/Cherragon/cherragon-contexts/tree/93ffcde3fa6a76889a8111ca0d5ce1a788191d48/scripts/airbyte); do not infer current release values from this older tree.
- [External database](https://docs.airbyte.com/platform/deploying-airbyte/integrations/database), [Scaling Airbyte](https://docs.airbyte.com/platform/operator-guides/scaling-airbyte), [Kubernetes node autoscaling](https://kubernetes.io/docs/concepts/cluster-administration/node-autoscaling/). Upstream recommends dedicated DB for reliability; Cherragon deliberately chooses shared physical PostgreSQL subject to isolation, headroom and recovery proof. Airbyte tests PostgreSQL through 17; 19 is a required compatibility gate if used, not assumed supported.
- Existing Cherragon design documents: ABF-SPEC-01 (fork specification), ABF-PLAN-01 (fork implementation plan), and the resource right-sizing specification. This extends deployment guidance only; retains their feature-first sequencing and security gates. Later owner-approved resync and fork decisions take precedence over historical proposals. Re-resolve exact revisions and actual deployed BOM before implementation; no demand to reopen ABF-00.

## 3. Architecture and ownership

```mermaid
flowchart TB
  CX[Contexts / authorized sync lifecycle] --> API[Airbyte server / API]
  API --> WK[Airbyte worker + native scheduling]
  WK <--> T[Temporal]
  WK --> WA[Workload API]
  WA <--> WL[Workload launcher]
  WL --> J[Ephemeral connector pods]
  MS[Manifest server] --- API
  CR[Cron / maintenance] --- API
  API & WK & WA & T --> PG[(Shared PostgreSQL)]
  API & WK & WA & J --> S3[(Shared object storage)]
  J --> AC[Account / scoped credential resolution]
  J --> LAND[Existing governed landing]
  LAND --> CX
```
Logical responsibility view; actual call graph/storage clients must be traced in ABR-00. Airbyte owns scheduling, job state, attempts, checkpoints and execution. Contexts owns tenant/source binding, approval, run admission, landing validation, normalization and publication; Account owns WorkOS Vault/Pipes and credential resolution. Infra owns provisioning, IAM, networking, policies, backup, capacity and cost; the platform fork owns native deployment seams; Context installer owns lifecycle integration. Keep release namespaces and scoped service accounts, and existing jobs namespace boundaries (validate actual configuration). Share the cluster, not arbitrary access.

## 4. Shared PostgreSQL contract (ABR-S01)

**Required:** the common PostgreSQL service/cluster supplies Airbyte platform state and Temporal primary and visibility stores. Separate logical databases and narrowly scoped identities per installation/environment. Proposed names: cherragon_airbyte_db, cherragon_airbyte_temporal_db, cherragon_airbyte_temporal_visibility_db; adjust naming to actual Infra convention and template support. Airbyte's native config/jobs schema arrangement remains native; do not invent extra physical DBs. Separate prod/staging and customer data-plane boundaries according to existing tenancy policy.

Infra bootstraps databases/roles idempotently, using its existing privileged provisioning mechanism. Airbyte and Temporal receive precisely the permissions necessary for their workloads, including schema changes when their native migration mechanism requires them. No cluster superuser, CREATEROLE, replication or broad CREATEDB privilege for runtime. Prefer separate migration and runtime principals where native bootloader/version checks support it; otherwise use a service-local owner role only for the explicitly scoped logical DB, document required DDL and restrict paths. No role may connect to or mutate unrelated service databases; explicitly revoke inappropriate PUBLIC CONNECT/schema grants for Airbyte databases and enforce inverse isolation from other DBs using approved role policies. Do not casually revoke shared roles across existing apps. Negative tests using actual principals required.

Use database TLS with hostname/CA verification in production, private routes, existing secret references and rotation. Validate driver options in generated manifests and real sessions. Do not assume PgBouncer transaction pooling works for Flyway, Temporal or every driver path: prove compatibility including locks, transactions, prepared statements, reconnects and migrations; route unsafe/unsupported paths directly or through qualified session pooling. Never weaken TLS to make pooling work.

Set role/pool connection budgets, per-component replicas and timeouts based on measured concurrency, total DB capacity, other Cherragon service demand and reserved operator/failover headroom. Monitor connections, query p95/p99, locks, transactions, WAL, IOPS, storage growth, replication lag and restore; test database failover while syncs run. Prove shared DB does not starve Account/Contexts/other services. Capacity expansion is Infra-managed; no automatic separate instance as a workaround. If shared isolation or availability cannot be met, stop for an explicit design exception.

### Temporal setup
Keep native Temporal service warm. The reviewed chart version uses temporalio/server 1.30.8; its autoSetup schema init may create databases and its namespace sidecar waits for cluster health, creates default namespace if absent and sleeps indefinitely. Pre-create dedicated stores; prove exact DBNAME/VISIBILITY_DBNAME and TLS options through template and actual runtime. Evaluate SKIP_DB_CREATE first; if separately managed schema/namespace provisioning is reliable, use matching admin-tools as a bounded one-shot operator/Helm release step, then qualify autoSetup=false for normal runtime. This removes the idle setup sidecar and repeated schema init only after upgrade, reinstall, failure and namespace retention checks. Never disable schema management without an explicit owner/versioned migration procedure. Do not share a Temporal instance with other services or move its histories into Resonate in this phase.

## 5. Shared object storage contract (ABR-S02)

Use the existing object-storage service: shared AWS S3 in AWS deployment; shared LocalStack S3 for local development. Future compatible providers require exact client/endpoint, signing, addressing, TLS and semantics proof; no claim compatibility based on API labels. Airbyte release must not start MinIO. Use service/environment-scoped buckets or prefixes according to native bucket selection and installed clients; assign explicit storage class and retention owner for each:
- logs and audit logs (operational/security retention and redaction rules);
- connector state/checkpoint objects (durability, no blanket expiry);
- workload outputs and activity payloads (retain until workflow/recovery references settle plus approved retention);
- destination landing (existing Context contracts, completely separate authorization/retention from platform internals).

Create resources via shared Infra, idempotently. Runtime should not need general create/delete bucket rights or unrelated object access. Prefer workload identity on AWS where verified for every Airbyte storage client; otherwise use scoped secret delivery and rotation. Grant only the list/read/write/delete actions needed by each exact client and bucket/prefix (including multipart operations as required). Test both allowed operations and denied cross-bucket/tenant access; no unrestricted node role or shared root S3 credentials. Keep platform storage identities distinct from connector destination credentials and Account-managed provider grants. Preserve encryption, backups/versioning policy, integrity checks, object lifecycle and applicable retention requirements. Logs must not expose material.

Validate state/checkpoint read/write, workload output transport, activity payload retrieval, logs, retry recovery, large objects and destination landing from fresh install and migrated data. LocalStack endpoint and path-style support must be traced through every real client; no fallback to MinIO, no comments-only endpoint assumption.
 
## 6. Configuration and minimum platform (ABR-S03)

The source chart supports these stable intent keys, **not a complete installable values file**:

```yaml
postgresql:
  enabled: false
minio:
  enabled: false
global:
  database:
    type: external
    host: <infra-private-endpoint>
    port: 5432
    name: <airbyte-db>
    secretName: <scoped-secret-ref>
  storage:
    type: s3
    secretName: <scoped-secret-ref-if-required>
    bucket:
      log: <infra-bucket>
      auditLogging: <infra-bucket>
      state: <infra-bucket>
      workloadOutput: <infra-bucket>
      activityPayload: <infra-bucket>
temporal:
  enabled: true
  database:
    host: <infra-private-endpoint>
    port: "5432"
```

ABR-00/01/02 must complete credential keys, storage auth/region/endpoint, Temporal names/roles and TLS according to actual helpers; fail preflight on missing values. No plaintext secrets in values, Git, command history, logs or receipts. Preserve native feature flags and license/entitlement boundaries. Release acceptance includes Helm lint/render, hooks and actual pod/secret references, no bundled DB/MinIO workload/service/PVC, no external publicly exposed Airbyte UI or endpoint by default. Existing cluster/network and namespace policies own ingress and cross-namespace flows.

| Component (reviewed default) | Initial policy | Optimization test |
|---|---|---|
| server (enabled) | warm | API/config/auth and scheduling dependencies; JVM and DB pool |
| worker (enabled) | warm | Temporal task polling, active/queued syncs, retry/cancel; safe replica concurrency |
| workloadApiServer (enabled) | warm | claim/heartbeat/settlement APIs and recovery |
| workloadLauncher (enabled) | warm | queue polling/claim/launch, orphan cleanup and reconciliation |
| temporal (enabled) | warm | durable workflow history, scheduling, restart/failover, migrations |
| cron (enabled) | warm until proved | trace each periodic task, cadence, cleanup, maintenance and leader/replica semantics; only convert to scheduled jobs if equivalent |
| manifestServer (enabled) | warm until proved | trace runtime qualification, declarative manifest operations and callers; only reduce/activate on demand if all request paths and deadlines permit |
| airbyteBootloader (enabled) | one-shot | retain install/upgrade migration hook, no resident process |
| schema init / namespace setup | one-shot / conditional sidecar | qualify explicit provisioning and removal of persistent helper |
| webapp, temporalUi, connectorRolloutWorker, metrics component, keycloak, directJobRunner, featureflagServer (disabled defaults) | no enablement-by-default | validate actual flags and dependencies; do not disable required auth or telemetry |
| PostgreSQL, MinIO (enabled defaults) | prohibited as release resources | use shared infrastructure instead |
| connectors, orchestration/sidecar/init containers for check/discover/sync | transient | measure actual pod composition, ensure recovery and bounded cleanup |

Actual rendered chart and BOM determine count; do not confuse enabled flags with deployments or examples with requests. Single replica is an initial isolated profiling hypothesis, not HA commitment or production default. Production replicas, probes, anti-affinity, disruption budgets and graceful termination must satisfy service SLO and failure-domain requirements. Maintain separate process roles rather than introducing a single combined custom JVM.

## 7. Right-sizing (ABR-S04/S05/S06)

Collect per-container CPU usage/request/limit, throttling, memory RSS/working set, JVM heap/nonheap/native/thread/direct memory, GC pause, restarts/OOM, startup/readiness, ephemeral disk and network; include init, sidecar, orchestrator, Temporal and all auxiliary pods. Attribute DB and storage demand, including idle polling. Compare baseline, shared dependency move, tuned platform, then job tuning as independent experiments. Use the existing telemetry pipeline; enable native metrics/export where supported, no duplicate collector stack.

Do not declare all default components light; most reviewed resource fields are empty. Begin in isolated environment with conservative measured requests and memory headroom, peak and recovery tests, then iteratively reduce one role at a time. CPU request should cover measured normal load with margin; CPU limits must not cause deadline misses under bursts. Memory limit must allow measured non-heap and buffering, not simply equal JVM heap. Record chosen requests/limits, replicas, GC/heap flags, measured p50/p95/p99/peak, load definition, headroom and rollback. No production blanket 0.5 CPU/512 MiB target. Profile Cron/Manifest alternatives only after dependencies and recurrence proven.

Connector profiles: check, discover, incremental, full refresh/backfill; qualify actual low-code and native connectors (including Gmail/Drive and a database source), wide rows/files, rate-limited source, slow destination. Measure aggregate pod scheduling request (all concurrent containers and init/overhead rules), data volume, runtime, disk, OOM/cancellation and retries. Inspect precedence of definition, connection and instance overrides; assert resolved **pod spec** for all workload types and prevent arbitrary tenant overrides. Use reviewed bounded profiles, not one universal resource size.

## 8. Self-managed scaling (ABR-S07)

Three separate mechanisms:
1. Native Airbyte admission/worker/launcher concurrency controls how many jobs enter execution. Verify exact meaning and scope of worker maxSyncWorkers/maxCheckWorkers/maxNotifyWorkers and launcher/queue controls at pin; don't assume a per-replica value is a global cap.
2. Kubernetes schedules transient workload pods. Warm platform runs on shared general capacity; eligible small connector pods may use shared compute headroom; heavy/burst jobs use a separate logical pool/profile with labels, taints, quotas and priority where needed. Avoid a dedicated physical pool with forced idle capacity initially. Keep separate quick checks/discovery capacity to avoid starvation. Apply resource quota/limit enforcement and least privilege to jobs namespace. Admission must not count a pending Pod as completed or create duplicate jobs on retry.
3. Infra optionally adds/removes **billable** burst nodes. Start AWS with existing supported node provisioner; no new autoscaler if current implementation suffices. Test scale-from-zero, maximum/minimum, cold image pull, capacity unavailable, drain and node interruption under actual placement rules. Only scale burst capacity to zero when no running/pending eligible work needs it and warm general capacity still meets scheduling SLO. A minimum warm burst node is permissible if measured five-minute cadence requires it. Avoid idle oscillation with stabilization and cooldown based on measured arrival/setup time. On fixed-price dedicated servers, pod removal frees capacity but does not reduce the bill until hardware is returned or fewer machines suffice.

Platform HPA is **optional**, never blanket enabled. Prefer measured stable replica baseline. Add per-role horizontal scaling only after proving safe claims/leases, duplicate suppression, replica-aware concurrency, idempotency, graceful downscale and bottleneck metrics. Use queue age/backlog or other qualified leading signal alongside utilization; cap replicas for DB/pool capacity. Cron/scheduler/leader semantics must not be assumed horizontally safe. No scale-to-zero of server, worker, launcher, workload API or Temporal while installation is active. An intentionally stopped environment requires separate maintenance drain/resume and explicit authorization.

### 8.1 Recurring sync and admission
Keep Airbyte native schedule and connection/checkpoint identity; do not create a Cherragon scheduling loop. For existing separately authorized recurring syncs, preserve standing authorization and per-operation revalidation, exact active connection binding, run provenance, publication guard, revocation, retries and cancellation. No newly enabled schedules by deployment change. Five-minute cadence is an explicit target test profile only when approved/supported at the selected release. Schedule must tick while no connector pods exist; subsequent job creates pod on demand. Under overload, record due -> created -> admitted -> pod scheduled -> started -> terminal and queue delay; retain upstream overlap/coalescing semantics, never silently invent catch-up behavior. Trace and qualify observed downtime behavior, including missed schedules, long runs crossing next intervals, restart during active work, duplicate notifications, retry and pause/revoke while queued. No reset, full resync or credential widening to conceal failures.

### 8.2 Capacity and backpressure
Size from offered load: work arrivals lambda per second times mean service duration W gives approximate offered concurrent work L=lambda*W (steady state assumption; use observed distributions for bursts). E.g. 100 connections every 300s with 30s mean job duration imply ~10 concurrent jobs before bursts/retries; not a deployment estimate. Compute admissible concurrency by minimum of packing, DB, S3, egress, provider quota, worker and tenant limits; simulate heterogeneous CPU/memory/disks and reserve quick-job/interactive headroom. Use stable priority/fairness mechanisms and per-tenant budget where already supported; prove tenant isolation. If absent, specify narrowly scoped extension separately, not an extra scheduler. No retry storm or unchecked growth when capacity is saturated; alert on oldest eligible job and queue age, distinguish quota waiting from compute wait.

## 9. Operational safety and migration (ABR-S08)

- Fresh isolated install first; then migration rehearsal with representative persisted connections, jobs/attempts, workflow histories, namespace, state, output and logs. Pin chart/image digests, actual PostgreSQL major, schema versions and secret references.
- Quiesce admission through supported maintenance controls; drain or explicitly cancel and reconcile jobs; snapshot databases (including Temporal stores), object versions/manifests and configuration at coordinated recovery boundary. Prevent two active schedulers/launchers against identical restored state; preserve IDs and secrets references. Copy and checksum objects; validate references, destination paths and stream checkpoints.
- Version upgrades are independent of persistence move unless compatibility requires a combined qualified rehearsal. Never Helm-rollback incompatible schema changes or assume database restore reverses destination writes. Reconcile externally committed effects and Context publication evidence; use forward recovery where downgrade unsafe. Keep old durable state fenced and recoverable until approved retirement. No destructive PVC deletion/uninstall on live release without explicit approval.
- Readiness and health include real DB/object access and Temporal workflow processing, not merely process existence. Set alerts on schedule lag, backlog, errors, retries, workload orphaning, DB saturation, object-store errors, memory/CPU throttling and provider quotas. Prove least privilege and secret rotation without raw material leakage. Support install, reconfigure, upgrade, pause/drain, restart, restore and rollback via documented runbooks.
- Shared dependencies concentrate failure risk: agreed RPO/RTO of existing data plane and backup/restore capacity are required; rehearse dependency outage and failover while protecting other services. No silent production exceptions.

## 10. Cost and release decision (ABR-S09)

Build comparable baseline/candidate ledger with same build/fixtures, region, node pricing and workload:
- idle platform reserved and actual CPU/RAM/disk; node allocations including shared headroom;
- per successful job and attempt vCPU-seconds, GiB-seconds, run duration, records/bytes/objects, retries, provider throttling;
- marginal PostgreSQL connections, storage/WAL/IOPS and backup, S3 storage/request/egress/retention, observability and migration cost;
- incremental cloud node-hours or dedicated capacity actually retired/avoided. Shared fixed costs remain in total platform bill, allocate them explicitly or report as sunk shared capacity and show both views.
Report actual billed/billable cost per month, marginal cost per successful sync, and resource utilization improvements separately. Use measured 730-hour equivalent for illustrative monthly normalized comparison, real billing interval for invoice proof. Node-based billing means reducing requests alone does not reduce spend.

Proposed qualification targets for owner review: warm scheduling p95 due-to-start <=60s for eligible short recurring workloads within qualified warm capacity (exclude explicit provider/user admission pauses, report separately); p99 and worst case disclosed; no lost/duplicated logical execution or unauthorized access in controlled tests; successful publication/state behavior identical to baseline; no uncontrolled retry/orphan pods; no degradation beyond the existing service SLO for co-located workloads. For burst cold starts report p95/p99 separately and choose minimum warm capacity accordingly. Measure sustained five-minute schedule across at least 24h plus burst and failure scenarios; not a blanket sync completion promise. Agree workload mix, load envelope, SLO/RPO/RTO, cost cap and acceptance thresholds in ABR-00 before production. Pass only if actual tested conditions, evidence and residual risks are accepted by independent reviewer and owner. No savings percentage claimed today.

## 11. Implementation boundary
Track ABR-00 through ABR-09 in companion plan: ABR-00 inventory and baseline; ABR-01 shared PostgreSQL; ABR-02 shared object storage; ABR-03 deployment; ABR-04 warm sizing; ABR-05 optional components; ABR-06 connector profiles; ABR-07 scaling; ABR-08 migration/recovery; ABR-09 economics and release. Current Context production qualification and fork roadmap continue; these documents authorize no feature activation or deployment. The deployment optimization can be designed in parallel, with changes isolated and release separately approved. Current license and commercial-use review (Airbyte platform Elastic License and applicable entitlement rules) remains a release prerequisite; do not bypass restrictions.
