# ABR-05 · Optional component decisions

**Source/render decision: retain all seven warm services and native setup.**
Observed load, failure equivalence and savings are **BLOCKED** on live
fixture access. The shared deployment guard rejects removing these
dependencies before qualification.

| Component | Source and render evidence | Decision |
|---|---|---|
| Server, worker, workload API, launcher | Ordinary Deployments and service/queue/API paths mapped in ABR-00 | Warm: native request, scheduling, workflow and launch/reconciliation paths. |
| Cron | `WorkloadMonitor` fails expired claims, heartbeats and starts and ages out workloads through the native API. It also monitors queue depth and prunes queue records. `SelfHealTemporalWorkflows` has a 10s schedule. `DbPruneWorkflow`, `DsrDeletionTimeoutWorkflow`, `DefinitionsUpdater`, `DeclarativeSourcesUpdater`, `OrphanedSecretConfigCleanup`, `DataplaneHeartbeatCleanup`, `DomainVerificationJob`, `ConnectionEntitlementsValidator`, `WorkloadPurgeWorkflow` and `DataWorkerUsageReconciliationCron` have independent triggers. | Keep warm. Splitting selected polling into Kubernetes CronJobs would need equivalence for all these schedules, feature conditions, deadlines, shutdown behavior, locks and idempotence. |
| Manifest Server | `ManifestServerManifestProcessor` uses the native Manifest API client, selected in `ConnectorBuilderProjectsHandler`. The sample candidate renders its Deployment and private Service. | Keep warm. Fixture matrix includes runtime definition qualification and manifest processing, API errors and deadlines, and spec/check/discover/sync for approved declarative connectors. |
| Bootloader | Pre-install/upgrade hook, migration and auth/data-plane revalidation | Retain one-shot. A completed hook record is expected. |
| Temporal init and namespace helper | Matching 1.30.8 admin-tools image. `autoSetup=false` removes both. The helper checks health, creates default namespace with 24h retention if absent and then sleeps. Its requested 50m CPU/64Mi and limits 200m/256Mi are chart settings. | Keep both until versioned migration and namespace readiness can be proven together. Preserve existing namespace retention; the configured history default does not establish installed retention. |
| Webapp, Temporal UI, Keycloak, direct job runner, rollout worker, optional metrics deployment, feature flag server | Absent from default candidate rendering | Keep disabled by default. Retain native API auth, allow existing flag/licensing configuration, enable selected metrics exporters through existing telemetry. |
| Connector Pods, init/orchestration/sidecar containers; optional profiler/file transfer | Dynamic workload factories, no resident resources in the candidate chart | On demand. Profile and qualify separately, including extra security/ephemeral-storage requirements. |

No one-shot replacement is required for this package's retain outcome. Before
removing the Temporal helpers, provision/test the exact schema versions with
the pinned tools, capture `temporal operator namespace describe` and cluster
health, verify read/write/namespace equivalence and readiness on repeat startup
and upgrade. Inject missing and outdated schemas and missing namespace in a
separately approved fixture and require a prompt clear failure with supported
recovery. For Cron inject interrupted claims, heartbeat loss, repeated
notifications and missed runs, then prove identical terminal results, lease and
Account settlement and all maintenance recurrences. Repeat using the same
authorized fixture, actual metrics and ready probes before considering
alternative sizing or lifecycle. Retain on incomplete qualification.
