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
| `AIRBYTE_ACCOUNT_ATTEMPT_LEASE` | Workload API lease duration, default `PT30M`. Set it within Account's policy maximum and long enough for qualified renewable workloads |

The workload API uses `CREDENTIAL_AUTHORITY_CA_FILE` for the private data listener certificate trust. The Airbyte server uses the data origin and existing profiles and inventory configuration. The machine token belongs only on the workload API and cron. Workload containers receive a scoped ephemeral attempt capability through the existing initializer. Static material uses the private `/resolve` endpoint and renewable credentials use `/token`. Both retain the existing authentication and typed response formats.

Airbyte calls the two attempt methods on `cherragon.account.v1.CherragonCredentialService`. The descriptor is a subset of Protos revision `7bf44c4307d9ece106ddf82648f9c6eb59a781ab`. Before any establishment RPC, Airbyte persists a fixed expiry, exact scope, attempt and operation identifiers, and the digest of the launch secret in the native workload row. A replay with the same request uses the stored identity and expiry. A native retry has a new workload and secret. Terminal transitions drive settlement, with a retry from the native heartbeat monitor if Account or the caller was interrupted. A partial, definitively refused open fences all its group IDs, including IDs Account never received. During an uncertain RPC, the normal workload client retries its original request with the same digests.

## Cutover and result delivery

Drain or cancel old workloads before enabling direct Account access. Verify legacy source associations against authoritative provisioning records because pre-cutover Platform rows do not record the provisioning principal. Keep unverifiable records inactive for repair. The workload-only schema change adds the recovery fields and a partial index. It does not rewrite existing sources or connections.

Airbyte retains native checkpointing, destination delivery and result notification. The current notifier records failed deliveries without durable webhook redelivery. Contexts can reconcile exact jobs through the existing native result APIs. A lost manual submission response cannot be recovered by adopting the most recent scheduled job. The existing S3 landing layout can contain output from multiple attempts. Treat ambiguous partial output as unverified and validate recovery independently before rollout.
