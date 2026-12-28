# Account credentials in native Airbyte workloads

Contexts attaches credentials in Account and provisions Airbyte using its existing instance-admin application. Managed source creation requires an authenticated Airbyte instance administrator. Regular source creation continues to use workspace permissions. The Config API accepts `credentialBindings` and the existing `__credential_admission` source metadata. The metadata correlates an existing Account tenant, workspace and Context connection. Airbyte stamps expected material checks and strips the metadata before invoking connectors. Existing references, source IDs, connection IDs, destination IDs and checkpoints use their existing storage.

The control plane verifies persisted source configuration, native workload scope, approved profile, image, runtime and observed manifest. Managed READ also requires an active native Airbyte connection using the stored source. Persisted provisional sources can run CHECK and DISCOVER before a sync connection is activated. Native sync calls and periodic schedules use the same credential preparation. Workload creation with managed source metadata over the Workload API is limited to internal control-plane clients. A data-plane caller opening credentials must own the workload's assigned dataplane.

## Account machine configuration

Configure the workload API and cron with `CREDENTIAL_AUTHORITY_ENABLED=true`, the private Account data origin in `CREDENTIAL_AUTHORITY_DATA_URL`, and these settings:

| Setting | Purpose |
| --- | --- |
| `AIRBYTE_ACCOUNT_RPC_URL` | Private HTTPS HTTP/2 origin for Account's gRPC listener |
| `AIRBYTE_ACCOUNT_WORKLOAD_TOKEN` | Account's independently registered Airbyte token, sourced from a secret |
| `AIRBYTE_ACCOUNT_RPC_CA_FILE` | Optional PEM CA bundle for the RPC listener |
| `AIRBYTE_ACCOUNT_DEPLOYMENT_EPOCH` | Account's Airbyte deployment UUID, needed by the workload API when establishing attempts |
| `AIRBYTE_ACCOUNT_ATTEMPT_LEASE` | Optional Airbyte cap, in ISO 8601 duration format. Keep it at or below Account’s configured installation maximum and at least as long as the required renewable sync duration |
| `AIRBYTE_ACCOUNT_LEGACY_ADOPTIONS_FILE` | Optional workload API path to a read-only cutover snapshot for verified legacy sources |

Airbyte gives CHECK and DISCOVER at least ten minutes or the respective configured native activity timeout if longer. READ derives its lease from `SYNC_JOB_MAX_TIMEOUT_DAYS` (three days by default). Keep these values aligned between workers and the workload API. A configured lease cap limits each operation. Match Account’s policy maximum to the deployment’s native READ timeout before enabling renewable syncs.

The workload API uses `CREDENTIAL_AUTHORITY_CA_FILE` for the private data listener certificate trust. The Airbyte server uses the data origin and existing profiles and inventory configuration. The machine token belongs only on the workload API and cron. Workload containers receive a scoped ephemeral attempt capability through the existing initializer. Static material uses the private `/resolve` endpoint and renewable credentials use `/token`. Both retain the existing authentication and typed response formats.

Airbyte calls the two attempt methods on `cherragon.account.v1.CherragonCredentialService`. The descriptor is a subset of Protos revision `7bf44c4307d9ece106ddf82648f9c6eb59a781ab`. Before any establishment RPC, Airbyte persists a fixed expiry, exact scope, attempt and operation identifiers, and the digest of the launch secret in the native workload row. A replay with the same request uses the stored identity and expiry. A native retry has a new workload and secret. Terminal transitions drive settlement, with a retry from the native heartbeat monitor if Account or the caller was interrupted. A partial, definitively refused open fences all its group IDs, including IDs Account never received. During an uncertain RPC, the normal workload client retries its original request with the same digests.

## Cutover and result delivery

Drain or cancel old workloads before enabling direct Account access. Pre-cutover source rows lack a trusted provisioning stamp, so Airbyte rejects their credential attempts unless their record appears in the workload API’s read-only cutover snapshot. Reconcile each source against authoritative provisioning records, including the exact Account tenant, workspace, resource and bindings, approved source configuration, and authorized native connection and destination. Keep unverifiable connections inactive for repair.

The snapshot is a JSON array with one record per verified source. Each record contains `sourceId`, `workspaceId`, `sourceConfigurationSha256`, `connectionId` and `destinationId`. For the digest, canonicalize the exact reference-bearing persisted source configuration as compact UTF-8 JSON with recursively sorted object keys, preserving array order, number and string values. Hash the canonical bytes with SHA-256 and use lowercase hex. Include the private correlation metadata in this digest. Source CHECK and DISCOVER verify the exact source and configuration. READ also verifies the exact native connection and destination. Mount the snapshot on workload API and roll the workload API deployment when changing the snapshot. Keep this file under deployment operator control. New managed sources acquire the trusted stamp through privileged creation.

Canceling a managed connection leaves it inactive while a native job or sync workload is still nonterminal. Repeating the disable is safe and rechecks native state. The workload schema change adds recovery fields and a partial index, preserving existing IDs and checkpoints.

Airbyte retains native checkpointing, destination delivery and result notification. The current notifier records failed deliveries without durable webhook redelivery. Contexts can reconcile exact jobs through the existing native result APIs. A lost manual submission response cannot be recovered by adopting the most recent scheduled job. The existing S3 landing layout can contain output from multiple attempts. Treat ambiguous partial output as unverified and validate recovery independently before rollout.

## Platform installation

Use the same Airbyte Helm chart for local and deployed installations. For a local Kubernetes cluster, use its kubeconfig context (for example, a local kind cluster) and install the site's ingress controller there. For an existing release, keep the current context, release name, namespace, database, object store, and volume settings. Take the normal database and state backups before changing the release. Pin the approved Platform image repositories and tags and the matching workload images in the site's Helm values. The local chart's default development tags are for chart testing.

Copy [the Account Helm overlay](../../tools/cherragon/airbyte/account-values.yaml) into the Airbyte deployment configuration and set the real origins and Account deployment epoch. Merge its component-specific environment, volume and mount lists with the site's values because Helm replaces lists when layering files. Prepare the named Kubernetes ConfigMaps with the approved `profiles.yaml` and `inventory.json` and the private `rpc-ca.pem` and `data-ca.pem` trust bundles. For a publicly trusted endpoint, omit its corresponding CA setting. Reference the Account token from the deployment secret manager using the `airbyte-account-workload` Secret key in the overlay. Keep the token out of Helm values, workloads, Contexts and logs.

Set up the API TLS secret referenced by the Helm overlay and the workload TLS secret referenced by the [workload read Ingress](../../tools/cherragon/airbyte/workload-ingress.yaml). In the workload manifest set the private hostname and existing release service name. Route both hosts to the ingress controller, and restrict workload ingress reachability to Contexts. Account's private HTTPS data listener must be reachable from native workloads. Its private gRPC listener must be reachable from workload API and cron over HTTP/2. Allow Airbyte's native notification sender to reach the Contexts HTTPS listener. Use certificates valid for the respective DNS names and distribute trust bundles when using private CAs. Local development uses the same hostname and TLS requirements with local DNS and a local CA.

Set `AIRBYTE_KUBE_CONTEXT`, `AIRBYTE_NAMESPACE` and `AIRBYTE_RELEASE` for the existing installation. Run the commands from the Platform checkout, using the current site values and the Account overlay.

```sh
bash tools/cherragon/airbyte/installation.sh render -f site.yaml -f account-values.yaml
bash tools/cherragon/airbyte/installation.sh up -f site.yaml -f account-values.yaml
kubectl --context "$AIRBYTE_KUBE_CONTEXT" --namespace "$AIRBYTE_NAMESPACE" apply -f workload-ingress.yaml
```

For an upgrade or a stop, pause native schedules and manual submitters in the maintenance window and wait for running native jobs and credential attempts to finish or cancel them through Airbyte. Check pending settlement before removing the older authority. The installer also checks for unfinished Airbyte job pods. Resume schedules after the upgrade and maintain the workspace ID and existing connection IDs. `installation.sh stop` scales release deployments to zero and preserves the release and its storage. Pause external autoscaling or reconciliation for those deployments during a stop. `installation.sh up` with the same values restores the chart's replicas.

To configure result delivery, provide the existing Airbyte application's ID and secret as `AIRBYTE_CLIENT_ID` and `AIRBYTE_CLIENT_SECRET` from the secret manager. Set `AIRBYTE_WORKSPACE_ID` to the existing workspace UUID, `AIRBYTE_API_BASE_URL` to the HTTPS public API URL ending in `/api/public/v1`, and `AIRBYTE_API_CA_FILE` when that API has a private CA. Set `AIRBYTE_WEBHOOK_ORIGIN` to the Contexts HTTPS origin and supply `AIRBYTE_WEBHOOK_SECRET` from the Contexts operator through the deployment secret mechanism. Run `installation.sh notifications` to update native success and failure notifications for that exact workspace and verify readback. For `installation.sh check` also set `AIRBYTE_WORKLOAD_API_ORIGIN` to the private HTTPS workload host and `AIRBYTE_WORKLOAD_API_CA_FILE` when it has a private CA. The check lists the release resources, verifies the notifications and probes that the workload ingress requires authentication. Keep ingress access logs from recording the webhook secret path segment. Give the Contexts operator the workspace UUID, public API base URL, existing application credentials, private HTTPS workload origin and the applicable CA bundles. Give application credentials through the secret manager.

Rendering the chart and running the Python settings tests can be done locally without applying any cluster resources or triggering a sync.
