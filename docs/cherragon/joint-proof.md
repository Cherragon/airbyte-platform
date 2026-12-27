# Joint proof: Airbyte with a real Contexts and Account

How to run this fork in its own local cluster against a real Contexts admission URL and a real Account
data URL. Nothing here has been started yet. `tools/credential-fixture/joint/up.sh` does each step, and
`tools/credential-fixture/e2e` remains the proof against the fixture.

It is isolated: its own kind cluster (`cherragon-abf11-joint`), kubeconfig and secrets in a work directory,
its own proxy container and names. It opens no port on the computer. It must never touch the cluster
`airbyte-abctl-control-plane`. Its node joins the docker network `cherragon`, where Contexts and the private
listener of Account are.

## What is needed first

| Needed | Value |
| --- | --- |
| Platform images | all tagged `$PLATFORM_TAG` (`abf11-<short sha>`), listed below |
| Shared runtime | `RUNTIME_IMAGE`, `RUNTIME_VERSION`, `RUNTIME_DIGEST`, see below |
| Contexts | its branch for original connectors, with HTTPS in front of the admission route |
| Account | a build with `value_format: json_object` (Cherragon/cherragon-accounts#148), needed only for the JSON object connector |
| kind | v0.27.0, named by `KIND` when it is not on the path |

Do not run a Gradle build and this cluster at the same time on a computer with 34 GB.

### Shared runtime

```text
RUNTIME_IMAGE=cherragon/source-declarative-manifest:7.53.100
RUNTIME_VERSION=7.53.100
RUNTIME_DIGEST=sha256:5d61b81ac8e044aa97cdc62925d55526a81a7b4becf20241ae713808b95e8233
```

Built locally for arm64 from Cherragon/airbyte-python-cdk#3 at `46f3c390`. **Replace these three values together when
the runtime is built again.** The runtime runs unmodified here, unlike in the fixture proof, which adds a test CA to it.

The digest is the one that containerd gives the loaded image, which is the manifest digest inside `docker save`.
It is **not** the image ID that `docker images` shows. `up.sh <work-dir> measure` computes it without a cluster
and stops when it differs from the announced one. A runtime from a registry has another digest than the same
image loaded from a file, so approve the one that will run.

## Settings of Airbyte

Set by `values.yaml` and `up.sh`. The server and the workload API server use all of them, the bootloader only
the inventory.

| Setting | Joint proof |
| --- | --- |
| `CREDENTIAL_AUTHORITY_ENABLED` | `true` |
| `CREDENTIAL_AUTHORITY_CONTROL_URL` | `ADMISSION_URL`, locally `https://context-admission:8443/v1/internal/airbyte/credential-operations/admit` |
| `CREDENTIAL_AUTHORITY_CONTROL_TOKEN` | 64 lowercase hex characters, made once in `<work-dir>/admission-token`, from a Kubernetes secret |
| `CREDENTIAL_AUTHORITY_CONTROL_CA_FILE` | `ADMISSION_CA`, the CA of Contexts' admission certificate |
| `CREDENTIAL_AUTHORITY_DATA_URL` | `ACCOUNT_URL`, an origin without a path, locally `https://account-server:9443` |
| `CREDENTIAL_AUTHORITY_CA_FILE` | `ACCOUNT_CA`, the CA of Account's private listener. The runtime gets it too |
| `CREDENTIAL_AUTHORITY_ALLOW_HTTP` | not set |
| `CREDENTIAL_AUTHORITY_PROFILES_FILE` | `joint/profiles.yaml`: the bundled profiles and the two proposed ones |
| `CREDENTIAL_AUTHORITY_RUNTIME_INVENTORY` | `<work-dir>/inventory.json` |

On this computer:

* `context-admission` is an alias on the `cherragon` network, so the cluster finds it by itself. Its CA is
  `~/.cherragon/local-tls/ca.pem`.
* Account's private listener is the gateway on port 9443 and answers only to the name `account-server`. On that
  network the name belongs to Account's own container, which has no such listener. So set `ACCOUNT_IP` to the
  gateway's address there, and the cluster resolves the name to it. Read it again after a restart of the gateway.
* That listener's CA is `~/.cherragon/local-tls/account-ca-strict.pem`. The older `account-ca.pem` next to it does
  not verify the current certificate.

## Settings of Contexts

`up.sh <work-dir> settings` prints them without the client secret. All start with `CONTEXT__CONNECTORS__`.

| Setting | Value |
| --- | --- |
| `AIRBYTE_ENABLED` | `true` |
| `AIRBYTE_API_BASE_URL` | `https://airbyte-joint/api/public` |
| `AIRBYTE_WORKSPACE_ID`, `AIRBYTE_CLIENT_ID`, `AIRBYTE_CLIENT_SECRET` | of this installation |
| `AIRBYTE_CONTEXT_TENANT_ID`, `AIRBYTE_CONTEXT_WORKSPACE_ID` | the Contexts scope that owns the test connections |
| `AIRBYTE_WORKLOAD_ADMISSION__WORKLOAD_API_ORIGIN` | `https://airbyte-joint-workload` |
| `AIRBYTE_WORKLOAD_ADMISSION__DATAPLANE_ID` | of this installation |
| `AIRBYTE_WORKLOAD_ADMISSION__PLATFORM_TOKEN_SHA256` | SHA-256 of the 64 characters, not of the bytes they encode |
| `AIRBYTE_WORKLOAD_ADMISSION__DEPLOYMENT_EPOCH` | a new UUID |
| `AIRBYTE_DEFINITION_APPROVALS` | the reviewed releases, made after the inventory below |

Contexts needs a certificate for both names from a CA in its bundle (`SSL_CERT_FILE`). `up.sh proxy` serves it from
`PROXY_CERT` and `PROXY_KEY`. The workload name answers only `GET` of one workload.

## Order

Every command is `tools/credential-fixture/joint/up.sh <work-dir> <part>` with the variables above exported.

1. `measure` pins the shared runtime.
2. `cluster` creates the cluster and joins the network. `images` loads the platform images and gives the runtime its
   pinned name.
3. `install` starts Airbyte. The first inventory approves only the runtime, because there are no specifications yet.
4. `versions` selects the four connector releases, which stores their specifications.
5. Measure the approvals:

   ```bash
   PROFILES_FILE=tools/credential-fixture/joint/profiles.yaml python3 tools/credential-fixture/e2e/inventory.py <work-dir>
   ```

6. Review `<work-dir>/inventory.json`, then `install` and `versions` again.
7. `proxy` and `settings`. Give Contexts its settings and the same releases, review its candidates, approve and restart it.
8. Create each source through Contexts, then CHECK, DISCOVER and READ, replay, outage, revocation and settlement.
9. `down` removes the cluster and the proxy.

## Inventory, approvals and digests

`inventory.py` measures and never guesses:

| Value | Source |
| --- | --- |
| `sourceDigest` | the published digest of the connector image (`RepoDigests`) |
| `specSha256` | canonical JSON of the specification in this Airbyte's database |
| `profileSha256` | canonical JSON of the whole profile, defaults included |
| `manifestSha256` | the bytes of `manifest.yaml` in the published connector image |
| `authenticators` | the manifest as the shared runtime itself resolves it |
| `approvalId`, `releaseId` | derived from what they approve, so they cannot be reused for something else |

Jobs name every image as `repository:tag@sha256:...`. The node pulls connector images from Docker Hub by their
published digest, so it needs the internet for them. The runtime is not published: `images` loads it and gives it the
name `docker.io/cherragon/source-declarative-manifest@<digest>`, because Kubernetes looks up a name with a digest
without its tag. Platform images are found by tag and are never pulled.

An approval in Contexts repeats values from this inventory, one entry in `profiles` per credential group:

* `revision` is `profileSha256` and `approval` is `approvalId`.
* `id`, `provider`, `kind`, `mode`, `secret_fields`, `reset_fields`, `constant_fields`, `detail_fields`, `allowed_values`
  and `expected_material_fields` are copied from the profile. Contexts refuses unknown fields, so leave out
  `requiredScopes`, `materialFieldTypes` and `materialValidationValues`. The revision covers them.

## Connectors and profiles

| Connector | Profile | State | Runs on |
| --- | --- | --- | --- |
| `source-postgres` 3.8.11 | `postgres.login` | bundled | original image |
| `source-gmail` 0.0.52 | `gmail.token.top-level` | bundled | shared runtime, original manifest |
| `source-bigquery` 1.0.6, JSON string | `bigquery.service-account` | **proposed**, in `joint/profiles.yaml` | original image |
| `source-okta` 0.4.3, JSON object | `okta.private-key` | **proposed**, in `joint/profiles.yaml` | original image |

The bundled `gmail.oauth` has the kind `oauth`, which Contexts does not know, so it cannot be used from there.

* **BigQuery** wants the whole service-account key as a string in `/credentials_json`, and offers no other login. The
  specification has no field that redirects the key. `source-google-sheets` is the alternative
  (`/credentials/service_account_info`), but it also offers OAuth, so its profile has to select the login.
* **Okta** is not a Google service account. None of the 597 sources in the public registry takes a service-account key
  as an object; every one takes a string. Okta's private key login is the closest published one: an object with a
  service application's private key, which the connector uses to get its own tokens. Account stores the whole object
  as JSON text of the kind `api_key`, including `"auth_type": "oauth2.0_private_key"`:

  ```json
  {"auth_type": "oauth2.0_private_key", "client_id": "...", "key_id": "...", "private_key": "...", "scope": "okta.users.read"}
  ```

Both proposed profiles pass the published specifications. Neither has run against its provider: that needs a test
project and a test Okta organization from the owner. The provider names `bigquery` and `okta` must match the ones that
the accounts have in Account.

## Images

| Image | Why |
| --- | --- |
| `airbyte/server`, `airbyte/bootloader`, `airbyte/db` | changed code or migrations |
| `airbyte/worker`, `airbyte/cron`, `airbyte/workload-api-server`, `airbyte/workload-launcher` | changed code |
| `airbyte/workload-init-container`, `airbyte/container-orchestrator`, `airbyte/connector-sidecar` | changed code, started for each job |

All ten need the same tag, because the server, the workload API server and the initializer share a contract. From
elsewhere: `temporalio/server:1.30.8`, `temporalio/admin-tools:1.30.8`,
`airbyte/minio:RELEASE.2023-11-20T22-40-07Z`, `airbyte/destination-postgres:3.0.24` and the node image that `up.sh` names.
