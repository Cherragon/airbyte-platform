# ABR-04 · Warm platform profiling

Status: **offline instrumentation prepared; right-sizing blocked on live measurements**.
Use the existing observer and the accepted site release. Keep resource values
and replica decisions qualified separately by role.

## Collect comparable evidence

```bash
# Select the authorized fixture context and namespace explicitly.
kubectl --context "$FIXTURE_CONTEXT" -n "$AIRBYTE_NAMESPACE" get pods -o json \
  | python3 tools/cherragon/airbyte/shared/inventory.py > warm-pods.jsonl
kubectl --context "$FIXTURE_CONTEXT" -n "$AIRBYTE_NAMESPACE" top pod --containers
```

Capture the same sanitized container inventory from the ordinary manifests, the
hooks and runtime pods (including bootloader while it runs). Include all
Temporal/schema/namespace helper containers separately. Keep full YAML,
credentials, customer URLs and job configuration out of the evidence ledger.

The chart binds `global.metrics.enabled`, `global.metrics.otlp.enabled`,
`global.metrics.step` and `global.metrics.otlp.collectorEndpoint` to Micrometer
export. For the authorized measurement overlay set both booleans true,
`step: PT30S`, and resolve `collectorEndpoint` to the reachable private OTLP
HTTP metrics URL ending in `/v1/metrics`. The existing Infra collector has
HTTP on 4318 and already exports metrics to OpenObserve. Confirm ingestion
with an actual point from each expected emitter, resource mapping and redaction.
Temporal and Manifest Server need their supported telemetry path or existing
container metrics. Treat missing series as missing evidence.

Use the existing kubelet/cAdvisor and kube-state-metrics series if the site's
collector exposes them. With an authorized namespace selector and verified
labels, start with these PromQL range queries or their equivalent in the
site's existing backend. Save the resolved query and time range per run.

| Observation | Example query or source |
|---|---|
| CPU cores | `sum by (namespace,pod,container) (rate(container_cpu_usage_seconds_total{namespace="$ns",container!="",container!="POD"}[5m]))` |
| Throttled share | Rate of `container_cpu_cfs_throttled_periods_total` divided by rate of `container_cpu_cfs_periods_total`, same labels; missing/zero denominator is unobserved. |
| Memory | Both `container_memory_working_set_bytes` and `container_memory_rss`, same labels; sample peaks and pressure/restart events. |
| Requests/limits | Pod API resources and overhead at each stage; use actual admitted specs and allocatable with DaemonSet/system reservations and neighboring workloads. |
| JVM | Micrometer heap/non-heap, GC pause count and duration, live threads, direct buffers; time-bound fixture-only native memory reports if needed. Keep separate from total container memory. |
| Startup/deadlines | Pod created, scheduled, image pulled, initialized/ready and first successful API/workflow/launch. Retain deployment rollout and bootloader timestamps. |
| Disk/network | Kubelet volume/ephemeral stats, IO, image pulls and pod egress for the time window. |
| Shared impact | PostgreSQL sessions/locks/WAL/IO attribution, S3 requests and throttle errors, OTLP accepted/dropped and peer service latency. |

Use the unchanged software and equivalent fixtures established in ABR-00.
Capture 30 min after steady idle, then continuous load, burst/backfill, rollout
and recovery. Report p50/p95/p99/peak for each role and scenario plus sample
count and missing intervals. Change one service at a time. Derive JVM heap
and container memory separately with headroom for non-heap/native spikes.
Validate the next constrained profile in pod specs and repeat all stages. A
measurement run passes when there are no unexpected restarts, OOM, throttling
deadline misses or peer SLO breaches and the observed rollout still fits the
node/DB budgets. Revert the affected service profile if it fails.

The Cloud environment has no running shared installation or site telemetry.
The commands above require the authorized private cluster, real backend and
workload fixtures. The bundled source comparator and local/AWS fixture
manifests linted/rendered with Helm 3.18.6. A local inventory extraction from
the candidate saw seven Deployments, the Temporal setup containers and the
bootloader hook. These are rendered fields. Requests, actual utilization,
p95/p99, correct sizing and savings remain unqualified.
