# Joint proof: Airbyte with a real Contexts and Account

How to run this fork in its own local cluster against a real Contexts admission URL and a real Account
data URL. `tools/credential-fixture/joint/up.sh` does each step, and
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
| Account | a build with `value_format: json_object` (Cherragon/cherragon-accounts#148). Both service-key connectors need it: the JSON object one for the format, the JSON string one because older versions refuse API keys over 512 bytes |
| kind | v0.27.0, named by `KIND` when it is not on the path |

Do not run a Gradle build and this cluster at the same time on a computer with 34 GB.

### Shared runtime

```text
RUNTIME_IMAGE=cherragon/source-declarative-manifest:7.53.100-r3
RUNTIME_VERSION=7.53.100
RUNTIME_DIGEST=sha256:5d24ec08e3c4e21edde97c18ffbe412979fa16086b04b06ec6d7fdac788e4d1e
```

Built locally for arm64 from Cherragon/airbyte-python-cdk#3 at `96548f0a`. `-r3` is only in the local
tag; Airbyte and Contexts name the runtime by its version and digest. **Replace these three values together when
the runtime is built again.** The runtime runs unmodified here, unlike in the fixture proof, which adds a test CA to it.

The digest is the one that containerd gives the loaded image, which is the manifest digest inside `docker save`.
It is **not** the image ID that `docker images` shows. `up.sh <work-dir> measure` computes it without a cluster
and stops when it differs from the announced one. A runtime from a registry has another digest than the same
image loaded from a file, so approve the one that will run.

## Settings of Airbyte

`values.yaml` and `up.sh` set them in the `extraEnv` of each service. `global.env_vars` would give every setting to
every service through a ConfigMap, so nothing of this belongs there. All names start with `CREDENTIAL_AUTHORITY_`.

| Setting | server | workload-api-server | bootloader | Value |
| --- | --- | --- | --- | --- |
| `ENABLED` | yes | yes | | `true` |
| `PROFILES_FILE` | yes | yes | | `joint/profiles.yaml`: the bundled profiles and the two proposed ones |
| `RUNTIME_INVENTORY` | yes | yes | yes | `<work-dir>/inventory.json` |
| `CONTROL_URL` | only to start | yes | | `ADMISSION_URL`, the whole address of the admission route |
| `CONTROL_TOKEN` | only to start | yes | | see below |
| `DATA_URL` | only to start | yes | | `ACCOUNT_URL`, an origin without a path |
| `CONTROL_CA_FILE` | | if the CA is private | | `ADMISSION_CA`, the CA of Contexts' admission certificate |
| `CA_FILE` | | if the CA is private | | `ACCOUNT_CA`, the CA of Account's private listener. Jobs and the runtime get it too |
| `ALLOW_HTTP` | | | | not set |

No other service reads any of them. The initializer gets Account's address and CA in the answer of the workload API.

* **The token** is 64 lowercase hex characters, made once in `<work-dir>/admission-token`. Only the workload API server
  sends it here, so only that service gets it, from the Kubernetes secret `credential-authority-token`.
* **The server** checks at startup that the addresses and a token are set. It contains the workload API too, but only
  external data planes call it there. This deployment has none, so the server gets a placeholder, and Contexts would
  refuse it. An installation with external data planes must give the server the real token and both CA files.

For the isolated Contexts and Account on this computer:

| Variable of `up.sh` | Value |
| --- | --- |
| `ADMISSION_URL` | `https://abf11-context-admission:8443/v1/internal/airbyte/credential-operations/admit` |
| `ACCOUNT_URL` | `https://abf11-account-credentials:9443` |
| `ADMISSION_CA`, `ACCOUNT_CA` | the test CA of each. They are different |
| `ACCOUNT_IP` | not set, because both names are unique on the network `cherragon` |

With the shared local services instead, the name `account-server` belongs to Account's own container, which has no HTTPS
listener. Set `ACCOUNT_IP` to the address of the gateway there, and use `~/.cherragon/local-tls/account-ca-strict.pem`,
because the older `account-ca.pem` does not verify the current certificate.

### What Contexts compares

* **Images.** `dockerImage` and `pinnedSourceImage` are the same string for every kind of source:
  `docker.io/airbyte/source-postgres:3.8.11@sha256:<published digest>`. A shared-runtime source keeps its own image
  there. Its runtime is in `credentialRuntimeImage` and `runtimeImage`:
  `docker.io/cherragon/source-declarative-manifest:7.53.100@sha256:<digest>`.
* **Nulls.** For an original image `runtimeImage`, `runtimeReleaseId`, `runtimeVersion`, `manifestSha256` and
  `authenticators` are present as JSON null in the stored CHECK, DISCOVER and READ inputs and, in snake case, in the
  admission request. Only `credentialRuntimeImage` may be left out instead.
* **Reading a source back.** `sources/get` returns `connectionConfiguration` without `__credential_admission`, each
  reference as `"**********"` (also one that stands for a whole object), and `credentialBindings` as
  `[{"bindingId", "profile"}]`.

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
   RUNTIME_IMAGE=cherragon/source-declarative-manifest:7.53.100-r3 PROFILES_FILE=tools/credential-fixture/joint/profiles.yaml python3 tools/credential-fixture/e2e/inventory.py <work-dir>
   ```

   It stops when the digest of `RUNTIME_IMAGE` is not the one that `measure` pinned.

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

The file holds `releases` and `connectors` only. Airbyte refuses to start with any other key, so an inventory
from before, with `"builder": []`, has to be measured again. `requiredScopes` in a profile is information for the reader:
Airbyte does not check the scopes of an account.

## Migrations

This fork adds two migrations of the configuration database, `2.1.0.054` and `2.1.0.055`.

* `055` adds a column with a different value in each row, so PostgreSQL rewrites the `actor` table and locks it meanwhile.
  This takes a moment on a large installation.
* The upstream project continues the same numbering, and its last one here is `2.1.0.051`. If it has added any number up
  to `055` at the next sync, look at this before the merge. The unused `052` and `053` are a problem too: Flyway runs
  without out-of-order migrations, so a database that already ran `054` or `055` refuses to start when a lower number
  appears that it has not run. On the same number, ours have to change. In both cases a database that already ran ours
  must be handled by hand, because Flyway knows migrations by number. A new database is not affected by the gap.

## Connectors and profiles

| Connector | Profile | State | Runs on |
| --- | --- | --- | --- |
| `source-postgres` 3.8.11 | `postgres.login` | bundled | original image |
| `source-gmail` 0.0.52 | `gmail.token.top-level` | bundled | shared runtime, original manifest |
| `source-bigquery` 1.0.6, JSON string | `bigquery.service-account` | **proposed**, in `joint/profiles.yaml` | original image |
| `source-elasticsearch` 0.1.5, JSON object | `elasticsearch.authentication` | **proposed**, in `joint/profiles.yaml` | original image |

The bundled `gmail.oauth` has the kind `oauth`, which Contexts does not know, so it cannot be used from there.

* **BigQuery** wants the whole service-account key as a string in `/credentials_json`, and offers no other login. The
  specification has no field that redirects the key. `source-google-sheets` is the alternative
  (`/credentials/service_account_info`), but it also offers OAuth, so its profile has to select the login.
* **Elasticsearch** wants an object in `/authenticationMethod`. Account stores the whole object as JSON text of the kind
  `api_key`: `{"method": "basic", "username": "...", "password": "..."}`. The profile keeps `/endpoint` for the
  connection's owner, because it decides where the login is sent. It is not a Google key: none of the 597 sources in the
  public registry takes a service-account key as an object.

Both proposed profiles pass the published specifications. **The BigQuery sync is deferred** (owner,
2026-12-27): with a made-up key the job reached Google, which refused it with `invalid_grant`, so no data has been read
yet. It needs a Google test project and a service-account key later. Elasticsearch
runs against the isolated `http://abf11_elasticsearch:9200`. The provider names `bigquery` and `elasticsearch` must match
the ones that the accounts have in Account.

## Images

| Image | Why |
| --- | --- |
| `airbyte/server`, `airbyte/bootloader`, `airbyte/db` | changed code or migrations |
| `airbyte/worker`, `airbyte/cron`, `airbyte/workload-api-server`, `airbyte/workload-launcher` | changed code |
| `airbyte/workload-init-container`, `airbyte/container-orchestrator`, `airbyte/connector-sidecar` | changed code, started for each job |

All ten need the same tag, because the server, the workload API server and the initializer share a contract. From
elsewhere: `temporalio/server:1.30.8`, `temporalio/admin-tools:1.30.8`,
`airbyte/minio:RELEASE.2023-11-20T22-40-07Z`, `airbyte/destination-postgres:3.0.24` and the node image that `up.sh` names.
