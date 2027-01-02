# Airbyte on shared infrastructure

This candidate uses the existing Platform chart and installer. Use an authorized
isolated release and the existing shared backing services. Verify site identity,
routes, secret ownership, isolation and the release BOM before use.
Qualification status and procedures are in [the deployment plan](../../../../docs/specs/deployment-optimization/PLAN.md).

## Compose the site values

1. Start with `values.yaml` and one of `local.yaml` or `aws.yaml`. Add the
   existing site and Account overlay, retaining component-specific list entries.
   Helm replaces lists. For Temporal this includes DBNAME, VISIBILITY_DBNAME and
   SKIP_DB_CREATE; set these and the SQL TLS CA/hostname only in `temporal.extraEnv`,
   not in global or component env/Secret maps. Set store coordinates and credentials
   through their native structured values, and the job storage Secret name only
   through `workloadLauncher.env_vars.AIRBYTE_WORKLOAD_S3_SECRET_NAME`. For Account preserve
   credential env, catalogue/trust mounts and the private API ingress. Preserve the separately managed native
   workload-read endpoint and notification configuration.
2. Supply five installation-owned internal buckets and the scoped identities
   through the site's existing secret delivery. Keep the Context landing
   destination separate. Provision the namespaces and reviewed bindings in
   `access.yaml` (the names there are examples). Confirm the DHCP/DNS, private
   DB/S3/Account/API routes and NetworkPolicy support from actual pods. Use
   narrow job-namespace egress rules for DNS, the private APIs, storage and
   approved provider routes. Prefer approved egress proxies or site policies
   where the network plugin cannot express provider destinations. Test that job
   pods cannot reach cluster/node metadata or unrelated services.
3. Pin the actual site chart archive and all image repositories and tags to
   verified release artifacts. Set `global.version` to the separately approved
   compatibility version for native connector requirements and migrations.
   Record image digests for the seven services,
   bootloader, Temporal schema/namespace tools and dynamic workload images.
   Pin private repositories per component when mixing Cherragon and upstream
   images. The chart's `global.image.registry` prepends a single string even to
   upstream repositories. Test native workloads with the approved original or
   declarative images and matching connector release catalogue.
4. Supply these existing Secret references. Chart-rendered references and
   Kubernetes Secret names/keys are evidence. Keep Secret payloads in the
   site's secret delivery system.

| Scope | Reference and default keys |
|---|---|
| Platform database | `airbyte-database`: DATABASE_USER, DATABASE_PASSWORD, CONFIG_DATABASE_REPLICA_USER, CONFIG_DATABASE_REPLICA_PASSWORD. Supply both replica keys even when using the primary fallback. |
| Temporal database | `airbyte-temporal-database`: DATABASE_USER, DATABASE_PASSWORD unless explicitly configured. Pre-create both stores. |
| Platform S3 | `airbyte-platform-storage`: AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY. The `aws` profile has no such Secret, see below. |
| Job S3 | `airbyte-job-storage` in jobs namespace: AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY. Scope to operations by platform containers there. |
| Bootstrap auth | `airbyte-auth-bootstrap`: keys referenced by the rendered bootloader, with real or explicitly empty values as required for native generation. Separate from `airbyte-runtime-auth`, which is created/updated by bootloader with stable identities. Preserve the latter in migrations. |
| Jobs data-plane auth | `airbyte-job-dataplane` in jobs namespace: configure the exact data-plane client keys used by the launcher. Deliver only the valid data-plane client ID/secret pair, for example by the site's secret manager after native bootstrap. Validate that the credentials match the registered Airbyte service account before admitting work. |

The bootloader uses a SelfSubjectAccessReview for Secret creation. Native RBAC
cannot constrain create by resource name. Limit that identity's namespace and
use the site's approved admission policy if a name restriction is required.
The jobs identity has token automount disabled and has no RoleBinding in the
example. Egress policy is pod-wide. Verify real container mounts/environment,
process namespace and native Account credential operation bounds with profiling
disabled until its shared-process mode is explicitly reviewed.

The `aws` profile sets `authenticationType: instanceProfile`. The server, worker,
workload API and launcher then take temporary S3 credentials, including the
session token, from the AWS role bound to their service account (for example EKS
Pod Identity). `S3StorageConfigTest` covers this credential path. The cron,
manifest server and Temporal use `airbyte-runtime`, an account without a role. The
chart refuses an account that they share with a component that uses storage. Job Pods
always use `airbyte-job-storage`, because a role would also reach the connector
container. A site without roles can select `credentials` and a `secretName`.

For AWS, use a credential-free JDBC URL with `sslmode=verify-full` and approved
PostgreSQL trust (for example `sslrootcert` with mounted CA or a qualified Java
trust-store factory). Temporal 1.30.8 uses `SQL_CA`, `SQL_HOST_NAME` and
`SQL_HOST_VERIFICATION` for runtime; the schema init consumes the same CA and
hostname through the SQL tool flags. Its port and credential references are
shared with Temporal runtime, and both logical databases must be named in
`temporal.extraEnv`. The local profile explicitly uses the
local PostgreSQL trust model and never supplies the AWS profile's defaults.

### Through PgBouncer

Tested with PgBouncer 1.26.2, PostgreSQL 19 and these images:

- **Warm services:** transaction mode works. Their advisory locks end with the
  transaction. PgBouncer needs `ignore_startup_parameters = extra_float_digits` for the
  JDBC and Go drivers, and `max_prepared_statements` above zero.
- **Bootloader:** it needs a session-mode route. Flyway holds its lock for the whole
  session. In transaction mode a run failed with "Unable to release PostgreSQL advisory
  lock". Set that route in `global.database.migrationUrl`.
- **Temporal:** set `temporal.database.engine: postgres12_pgx`. The default `postgres12`
  driver prepares and binds in separate round trips, and the server stopped with "bind
  message supplies 2 parameters" in transaction mode.

## Verify the candidate

```bash
AIRBYTE_RELEASE=airbyte AIRBYTE_NAMESPACE=airbyte \
  bash tools/cherragon/airbyte/installation.sh render \
  -f tools/cherragon/airbyte/shared/values.yaml \
  -f tools/cherragon/airbyte/shared/local.yaml \
  -f site.yaml -f account-values.yaml
python3 -m unittest discover -s tools/cherragon/airbyte/shared/tests -v
```

The tests use synthetic addresses, tags and bucket names, and require Helm 3
and PyYAML. They exercise ordinary and hook manifests, both profiles and
fail-closed overrides. Examine real cluster RBAC, credential delivery,
NetworkPolicy, Helm hook ordering, migrations and API auth before the existing
installer's `up`/monitoring flow. Its pod-only idle check is advisory. A live
install, upgrade or migration requires a separately approved fixture and
documented admission fence. Reconcile existing hooks/PVCs through the migration
procedure separately.
