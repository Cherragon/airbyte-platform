# ABR-08 · Shared persistence migration and recovery rehearsal

Status: **procedures ready for review; end-to-end qualification blocked**.
Requires a separately authorized isolated release and existing private
PostgreSQL, S3, Account, Contexts, Kubernetes and observability endpoints.
Use test-owned database roles/stores, buckets, accounts and destinations.
The Cloud workspace has no running shared deployment. This procedure has
not been executed.

## Fresh installation rehearsal

1. Record fixture permission, locked release and role manifest, deployment
   identity, usual versions and checksums, protected configuration and data
   ownership. Run the two profile renders and static regression suite. Run the
   DB/bucket bootstrap twice with the approved fixture provisioner. Verify
   PostgreSQL major/extension/driver compatibility, effective TLS/hostname and
   route, and privilege and shared capacity in both directions. Exercise
   `pg_stat_activity` and `pg_stat_ssl` read-only through an approved monitor
   and retain only sanitized session attribution. Exercise direct routes
   first. For a site-proposed PgBouncer route record `SHOW POOLS` and relevant
   pool mode and negotiate TLS, then qualify locks, DDL, prepared statements,
   failover/reconnect and simultaneous migration protection client by client.
2. List each accepted Helm hook, its dependencies and order. After approved
   installation run `helm get hooks` and `helm get manifest` through
   `tools/cherragon/airbyte/shared/inventory.py`; confirm actual running Pods
   use matching images and that old DB/MinIO resources, bucket hooks and
   Airbyte-owned DB/MinIO PVCs are absent from the fresh release. Verify DB and
   object access, namespace and workflow history, stable auth/data-plane
   identity, repeated reconcile and restart.
3. With an authorized operator impersonator, inspect the job identity with
   `kubectl auth can-i --as=system:serviceaccount:<jobs-namespace>:<job-account>`
   for `get/list secrets`, `create pods`, and `create pods/exec` in both
   namespaces. Verify actual pod service token absence, Secret key references,
   privileged mounts, process namespace and sanitized container env names.
   From actual job pods prove required private API, provider and storage
   reachability. Prove denied cluster access, metadata and peers. Exercise
   permitted launcher create/watch/delete and bootloader hook with least
   privilege. Use authenticated and anonymous calls to the private workload API
   and assert sandboxed mutations are rejected anonymously and across tenants.
4. Use the existing Contexts native test fixtures and official API routes.
   Verify authorized native/declarative spec/check/discover/manual sync,
   incremental and full refresh, optional authorized recurrence and abort
   while queued. Pin Account profile validation, verify settlement on exact
   native attempt, revoke and denial, and compare exact landing, checkpoints,
   Context publication and notification contracts. Inspect test-only sanitized
   logs and object metadata and compare stored checksums through restart.

## Upgrade and persistence move

1. Rehearse same-version persistence move independently of version upgrades.
   Export the original activation/schedule settings and exact job/attempt
   map. Through supported controls disable all incoming mutation/admission
   (private API ingress and existing clients) and pause native schedule
   admission. Verify that both manual and pre-existing scheduled fixtures
   cannot create work and wait for existing queue/claim/active and Account
   settlement drain or explicitly cancel and reconcile. The Platform
   installer's idle check is a pod census. Confirm separately with native job
   history, workload queue/claim state and Temporal workflow inventory that
   existing executable work cannot slip through the fence. Obtain operator
   approval of this site-specific fence.
2. Stop all old writers under that fence (including Cron, worker, launcher,
   server, workload API, Temporal and any independent ingress/client writer
   path). Record release fence, replica and rollout state. Confirm there are
   no remaining active app sessions, service routes or storage credentials
   with active writes. Use scoped firewall/role control that blocks old
   writers without changing peers, preserving an authorized backup principal.
   Keep the old deployment inactive while the candidate uses copied state.
3. At one quiescent recovery boundary snapshot Platform and both Temporal
   DBs and inventory all internal bucket object versions/checksums. Include
   runtime auth/data-plane identities, native secrets/secret-store references,
   and site/Account configuration through encrypted, restricted backup.
   Keep normalized IDs and external landing references. Restore into the
   approved candidate's scoped databases/buckets, and compare schema and FK
   integrity, Temporal namespace and histories, activation settings,
   workspaces, connectors, authentication, checkpoints and object
   checksums/content lengths. Measure recovery loss and elapsed time against
   owner-approved RPO/RTO. No global restore over peer databases or buckets.
4. Verify that the old release and stores remain fenced. Inspect actual old
   hook StatefulSets/Services/PVCs, PV reclaim/retention, their owner and all
   surviving references. Disabled hooks in a new render are not evidence of old
   hook/PVC deletion. Account for retained stopped storage through restore
   proof and explicit retirement authorization. Accept candidate only after
   its current Pods and connections use exclusively shared backing services.
5. Run the authorized fresh-install matrix against the migrated state and
   verify matching logical IDs and preservation of state/publication. Restore
   supported schedule and activation settings exactly once after the fixture
   hold is lifted. Never run two sets of writers against the same persisted
   identity.

## Failure and rollback criteria

Rehearse scoped DB/S3 denial/outage and failover, launcher crash, worker
restart, node loss, timeout after destination commit, credential revoke and
partial restore. Use authorized fixture-scoped fault injection; never stop
shared servers to inject a fault. Record exact pre/post job IDs, writer fences,
verified privileges and object/state changes. Rehearse failures on both
sides of each copy, restore, deployment and resume boundary. Confirm prompts
and alerts for failed auth/storage, queue age, pending/orphans, DB pressure,
retries and peer SLO degradation. Escalate through the existing owner and
on-call route on threshold breach. Verify operator access and secret rotation
using scoped fixtures and audited identity transitions.

Halt on failed isolation, missing history, checkpoint/ref mismatch,
unresolved settlement, incompatible schema or loss beyond the agreed RPO.
Before resuming old execution, fence candidate and reconcile external effects;
restore a verified coordinated set only when schema compatibility and data
ownership permit. Choose forward recovery after incompatible schema changes.
Helm rollback cannot restore durable state or reverse external writes. Track
RPO/RTO and outstanding effects before enabling execution. Preserve all
retained state until separately authorized retirement. License/entitlements,
security and owner release decisions stay in the ABR-09 gate.
