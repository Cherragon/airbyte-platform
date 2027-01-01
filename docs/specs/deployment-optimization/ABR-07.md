# ABR-07 · Capacity bounds and elastic workload qualification

Status: **native namespace quota candidate rendered; rollout, admission envelope
and autoscaling qualification blocked**. The profile leaves quota disabled
until measured resource values and API behavior are available. Setting
`global.workloads.namespaceQuota.enabled=true` requires an explicit capacity
budget and installs a native ResourceQuota in the dedicated jobs namespace.
Namespace Pod quota limits non-terminal pods, including scheduled and pending
ones, across launcher replicas. Aggregate requests/limits protect shared
capacity. Namespace quota has no effect on Airbyte's upstream unclaimed queue,
tenant fairness, or job retry behavior. An over-quota create can fail at the API
instead of creating an unschedulable Pod.

## Conditions for enabling controls

1. Establish the single installation's dedicated jobs namespace and test actual
   requests/limits for every operation per ABR-06. Check pod and resource
   limit enforcement with authorized test identities and exact job/pod IDs.
   Derive headroom from packable heterogeneous requests, observed service
   times and arrival bursts, shared DB/S3/egress capacity and provider quotas.
   Qualify per-tenant/queue admission and retain interactive capacity. If native
   controls plus quota cannot cover admitted, pending and pre-claim work, hold
   the installation-wide qualification and review the narrow missing control.
2. Keep platform fixed while qualifying. Preserve native launch and quick-job
   priority paths; check that normal/sync backlog does not starve interactive
   work under aggregate quota. Site Infra resolves supported placement, taints,
   capacity budget and disruption rules through its existing provisioner. Source
   chart and Infra checkout contain no evidence of the installed provisioner.
   No provider-specific or physical pool sizing value is selected here.
3. On authorized burst capacity, begin with zero eligible burst nodes only if
   the site provisioner represents a compatible node template. Assert the
   native launcher submits a Pod and the API admits it. Observe Pod
   Unschedulable, provisioner selection, node Ready, pull and launch before
   native timeouts. Measure warm and cold separately. Test maximum,
   unavailable capacity, cooldown, drain and node loss, and hold any warm
   count required for qualified latency. Quota refusal, intentional pauses,
   native overlap and provider throttling are distinct outcomes.

## Run the authorized schedule profile

Confirm five-minute support for the specific fixture through the native API
and assigned entitlement or flag. Never alter cadence, jitter or entitlement
to manufacture a pass. Native jitter uses waitTime.toMinutes() <= cutoff;
record both nominal and effective eligible due.

Record each logical execution with fixture, scenario, exact connection and
job ID, attempt/workload identifiers, due times, created, admitted, claimed,
Pod submitted, Pod scheduled, container started and terminal timestamps.
Annotate Coalesced, Overlap, Paused, Revoked, Denied, Retried, No-op or
Successfully published where applicable. Retain expected and observed
counts, backlog age and peers' p95/p99. Steady authorized five-minute schedule
runs at least 24h, plus an empty-headroom transition, long jobs crossing
intervals, manual/check during saturation, cold image pull, capacity denial,
provider rate limiting, cancellation, queued revoke and restart of each
worker/launcher/Temporal dependency. Reconcile duplicate or missed native
triggers and preserve checkpoints, Account settlement and Context publication.
Use provider and Kubernetes events to correlate delays and measure node hours.

Release only after the owner confirms the agreed p95 effective-due-to-start
gate, with nominal, p99 and worst case disclosed, zero unexplained lost or
duplicate results, no uncontrolled retries/orphans/starvation, peer SLO
preserved and zero live connector pods after settlement. Optional burst
scale-to-zero and any HPA need their own verified capacity and downscale
evidence. Roll back only to the last qualified limits and warm capacity.
