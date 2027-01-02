# ABR-06 · Native workload resources and concurrency

Status: **source and chart bindings reviewed; profile sizing and global
admission qualification blocked**. Fixture numbers in the render regression
are inputs to exercise precedence. They are not deployment settings.

## Workload paths

| Path | Mapping |
|---|---|
| Spec | Native launcher `SPEC_JOB_MAIN_CONTAINER_{CPU,MEMORY}_{REQUEST,LIMIT}` properties. At this pin no first-class spec resource stanza in the chart; set native bindings through `workloadLauncher.env_vars` in a qualified overlay. `specInit` uses the spec request. |
| Check/discover | `SchedulerHandler` selects definition requirements for that job type. `ResourceRequirementsFactory` merges the input with operation defaults. Init gets the combined connector and sidecar requirements; the sidecar uses its own settings. |
| Replication/reset | `PayloadKubeInputMapper` and `ResourceRequirementsFactory` resolve the orchestrator, source, destination and init separately; delegated architecture can supply another orchestrator profile. The source merges file-transfer storage when enabled. Inspect reset separately. |
| Defaults | Unit check at chart boundary tests explicit main key precedence over legacy, empty new main key preserving legacy, no legacy replication fallback, native SPEC env, 5G file-transfer backing values and the connector-specific default toggle. This test does not substitute for live definition/connection overrides or Pod API defaults. |
| Placement | Job namespace and account are installation settings. Launcher YAML exposes native general, check, discover and spec placement inputs. Use only through verified factory mapping; no arbitrary per-connection pod placement assumed. |
| Profiling | Optional shared process namespace and separate resources. Leave unqualified profiling disabled for shared operation unless authorized and verified with actual credential mounts. |

`ApplicationInitializer` assigns MAX_CHECK_WORKERS to the UI commands worker
and MAX_SYNC_WORKERS to the connection-manager and each configured native sync
queue. The old check/discover/spec workers registered for migration cases use
one each. The configuration count is per worker, not a cap on jobs. Compare
notification queue and executor settings independently and do not infer their
capacity. Launcher default/high-priority consumers apply launch parallelism,
poll batch and surge separately. Workload API state and claim/redelivery,
Cron monitoring and Pod lifecycle are separate accounting points.

## Required qualification

- Use the existing authorized shared release and test-owned fixtures. Capture
  actual admitted Pod spec/container inventory before cleanup for each spec,
  check, discover, small incremental, heavy incremental/backfill, wide file,
  slow destination, provider-throttled and reset/cancel case. Include stock
  and approved managed/declarative connector versions, Gmail/Drive and a
  database source. Record bytes, duration quantiles, resource usage, image
  pull, OOM/IO, queue wait and retries. Do not infer a Pod total from one
  container: account for concurrent regular containers, sequential init,
  restartable init sidecars if present and pod overhead.
- Exercise instance defaults, permitted per-definition and connection settings
  and conflicting values. Verify final CPU/memory/ephemeral requests and limits
  with the admitted Pod and record override privilege/denial. Test both
  connector-defaults modes and separate quick latency and capacity.
- Under multi-tenant burst and more than one replica, observe workload created,
  admitted, claimed, Pod pending/running and terminal counts by installation,
  tenant and queue. Repeat crashed launch, redelivery, heartbeats, quota/slow
  destination and cancellations. Verify cleanup and settlement release
  capacity. Qualify real global bounds under rollout surge and blocked
  launches, plus protection of neighboring SLOs.

Pass requires source and live Pod precedence agreement, bounded admitted and
pending behavior, correct state/publication/retry/cancel and no unapproved
override. Preserve the last qualified profile until these gates pass.
