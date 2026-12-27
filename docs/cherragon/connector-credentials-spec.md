# Connector credentials from an external authority

Design and task breakdown for the Cherragon Airbyte distribution.

| | |
|---|---|
| Status | Being implemented on local branches. The ABF-00 approval gate was waived for this work by the owner on 2026-12-25. |
| Date | 2026-12-25 |
| Platform revision read | `c5fc719fd0` (base `63d665f644`) |
| CDK revision read | `v7.53.0` |
| Account revision read | `3c0eb71f` (read-only) |
| Context revision read | `9165a77a` (read-only) |

## 1. Goal

A user connects an account once in the account service. Airbyte then uses that account without holding its long-lived credentials.

- Airbyte asks the account service for a secret or an access token and uses it for the job.
- When a token expires during a long sync, the connector asks the account service for a fresh one and continues.
- Connector manifests are not edited or forked.

### Decisions already made

| # | Decision |
|---|---|
| 1 | Account is the credential authority. Airbyte handles credential consumption and connector execution. |
| 2 | Refresh tokens and OAuth client secrets for connected accounts never leave Account. |
| 3 | Airbyte is built first against a **fixture provider**. Account replaces it during integration. |
| 4 | Account's blockers are fixed during integration (section 9). They do not hold up the Airbyte or CDK work. |
| 5 | Account will authorise "this workspace may use this connected account for Airbyte" and stop tying a policy to a connector image. The platform controls which images run. |
| 6 | Account will add a structured secret type for JSON keys, SSH keys and multi-part keys. |
| 7 | The right scopes are requested when the account is connected, using documented scopes for each connector. |
| 8 | Contexts stops managing connector authentication once integration is complete. |

### Out of scope

- Destinations. Account's operations are check, discover and read only. A destination that names an account credential is refused.
- Quota management.
- Connector Builder and custom connectors (section 8).
- A connect-account screen in Airbyte. Accounts are connected in Cherragon's own product.

## 2. Architecture

```text
             Account (fixture provider until integration)
               |                                   |
     control: open, settle               data: /v1/credentials/resolve
               |                               /v1/credentials/token
               |                                   |
     +---------+----------+              +---------+-----------+
     | Airbyte server     |              |                     |
     | Workload API       |              |                     |
     +---------+----------+              |                     |
               | open attempt            |                     |
               v                         v                     v
        Workload init container ---- secrets          Connector (Cherragon CDK)
               |                                      access tokens and renewal
               v
        connector config + attempt file
               |
               v
        Existing connector: CHECK, DISCOVER, READ
```

Each credential is delivered in one of three modes.

| Mode | Used for | Who delivers it | CDK change |
|---|---|---|---|
| **Material** | API keys, database logins, service account JSON, OAuth client-credentials logins, session logins | Init container writes the value into the field the connector already reads | None |
| **Renewable token** | Connected OAuth accounts with expiring tokens | The CDK calls the token endpoint, and calls again on expiry | **Yes** |
| **Fixed token** | Connected accounts whose access token does not expire during the job, such as some GitHub tokens | Init container writes the access token into the connector's token field | None |

**Session tokens need no CDK change.** The stored login is delivered as material. The CDK's existing `SessionTokenProvider` logs in and renews.

An **attempt** is Account's existing concept: a short-lived permission for one job to use one credential. It has an ID and a random secret. Account stores only the SHA-256 digest of the secret.

## 3. Coverage

Static classification of the 592 sources in the bundled registry, using their specs and the 513 published low-code manifests. **Nothing here has been run against a provider.**

| Path | Sources | Notes |
|---|---|---|
| Platform only (or no credential needed) | 501 | 433 low-code, 68 Python and Java |
| CDK token renewal | 63 | Low-code connectors with a user refresh token |
| Assess one by one | 28 | See below |

The 28 to assess individually:

- **11 Python:** Azure Blob Storage, GCS, Google Ads, Google Directory, **Google Drive**, Microsoft OneDrive, Microsoft SharePoint, **Salesforce**, SharePoint Enterprise, Smartsheets, Zoho CRM. These build their own provider logins, so the low-code CDK hook does not reach them.
- **10 low-code with a custom authenticator:** Amazon Seller Partner, AWS CloudTrail, Google Sheets, Jira, My Hours, Nexus Datasets, PayPal, Qualaroo, Salesloft, Younium.
- **7 low-code whose spec asks for a refresh token but which do not use the standard OAuth component:** Drift, eBay Finance, eBay Fulfillment, Microsoft Teams, Pardot, Reddit, Zendesk Chat.

Of the 63 renewable connectors:

- 26 use rotating refresh tokens. Moving renewal to Account removes the write-back problem for these.
- 18 build the token URL from config. The managed path ignores that URL.
- 15 include custom Python, and 3 of those also have a custom authenticator (Monday, Retently, Zendesk Talk). Test these individually.
- 33 declare where their OAuth fields live in the config, and 18 declare scopes. The rest need this written down (section 4.3).

Many of the 501 also offer a login through an API key or password alongside others. The count means at least the standard path is covered, not every login option.

## 4. Platform: binding a credential to a source

### 4.1 Saved reference

A source stores a reference, never a secret. Each field that the connected account fills holds:

```json
{ "_secret": "account:<binding_id>/<resource_id>/<profile_id>#<part>" }
```

- `resource_id` is what the account is attached to at the authority. The authority refuses any other use of it.
- `part` names a component: `username` and `password` for a login, the key names for a structured secret, and `value` for everything else.
- This is the shape Airbyte already uses for a secret kept in an outside store, so reading, copying and showing a source need no new storage type and no new rows.
- The coordinate is parsed strictly. Only an exact match counts as a reference to a connected account.
- The profile is part of the reference, so the Workload API can check it again when a job starts.

### 4.2 Choosing a credential

A source create, update or check request names the credential explicitly:

```json
{
  "credentialBindings": [
    { "bindingId": "<uuid>", "resourceId": "<uuid>", "profile": "gmail.oauth" }
  ]
}
```

Reading a source returns the same list, and shows a mask in the fields the account fills.

The server then:

1. Confirms the caller may edit sources in the workspace, using the existing source authorization rules.
2. Maps the Airbyte workspace to its Account tenant and workspace.
3. Confirms the profile is approved for this connector, and that the config has a valid address where the profile needs one.
4. Writes references into the profile's fields and fixed values into its non-secret fields.
5. Validates the result against the connector spec as usual, with a text placeholder in place of each reference.

A raw `account:` coordinate typed into a config field is refused, in both forms Airbyte accepts for outside secrets. The `credentialBindings` field is the only way in, so a reference always has an approved profile. The authority is not asked here. It decides when a job opens access.

The caller chooses the account, says what it is attached to and which profile fits it, and supplies settings such as a database address. Changing a field that says where the secret is sent needs `credentialBindings` again. So whoever may choose accounts for a source also decides where they are sent, as in any Airbyte.

**Workspace mapping.** A new table, `account_workspace_mapping`, holds `workspace_id`, `account_tenant_id` and `account_workspace_id`. Only an instance administrator can set it, through `POST /api/v1/account_workspace_mappings/set`. Jobs never accept tenant IDs from a request.

A link is permanent. Setting the same link again succeeds, and setting another one fails with 409. Saved sources and queued jobs rely on it, so there is no operation to change or remove one. If a wrong link was set, move the sources to a new Airbyte workspace and link that one. A deleted workspace counts as not linked, but its open attempts keep the identity they need to be ended.

### 4.3 Credential profiles

A profile describes how one connector consumes one kind of credential. Profiles are data, kept in one catalogue file and loaded at startup.

| Field | Example (Gmail) |
|---|---|
| Connector definition | `source-gmail` |
| Provider | the Account provider ID |
| Mode | renewable token |
| Required scopes | the least scope that can read, confirmed by test |
| Selector fields | `credentials.auth_type = "Client"` |
| Secret fields | `credentials.client_id`, `client_secret`, `client_refresh_token` |
| Placeholder fields | any required non-secret field, with a schema-valid value |
| Address fields | the fields that say where the secret is sent, such as `host` |
| Allowed values | the only values that settings may have which decide where a secret is sent |

- Generate a first draft from each connector's `advanced_auth` block where one exists. This covers 33 of the 63 renewable connectors. Write the other 30 by hand from their manifests.
- Declared scopes are a starting point, not the answer. Gmail's spec declares `gmail.modify`, which is wider than reading needs.
- Generate the **scope documentation** from this catalogue, so the connection screen and the runtime check use the same list.
- Some connectors need more than a token, for example an instance URL. It is an ordinary setting of the source.

The catalogue is `credential-profiles.yaml` in `airbyte-domain:services`. `CREDENTIAL_AUTHORITY_PROFILES_FILE` replaces it. A mistake in it stops startup.

Only a profile for a known connector definition can be used. Without one, the source keeps today's manual setup.

## 5. Platform: job start

### 5.1 Opening an attempt

The **Workload API** opens attempts. It already authenticates data planes, stores each workload's input and receives every terminal status. The init container never holds Account's service login.

`POST /api/v1/workload/credentials/open`

| Request | Response |
|---|---|
| `workloadId` | Authority URL and, for a private certificate authority, its certificate |
| For each binding: its profile and the SHA-256 digest of a new 32-byte secret | For each binding: attempt ID, mode, tenant and workspace IDs, expiry |

The Workload API:

1. Confirms the calling data plane owns the workload, using the existing `WorkloadIdRule`, and that the workload is not finished.
2. Confirms the **stored workload input** contains each requested binding. This also covers a check on a source that has not been saved yet.
3. Confirms the connector is not custom, matches the profile and, for renewable mode, runs on the shared runtime.
4. Checks the stored input against the profile's fixed and allowed values.
5. Records the whole request in a new `credential_attempt` table before sending it, including the digest. The secret is never stored.
6. Opens one attempt per binding with the authority. The operation is check, discover or read. The authority refuses if the account is not attached to that resource, or cannot be used.
7. Accepts only a receipt for that attempt, admitted until exactly the requested expiry, and records it. Anything else ends every attempt of the job.

If the answer is lost, the init container sends the same request again, and the authority returns the same attempt.

If the init container restarts, it makes a new secret and opens a new attempt. The older attempt for that workload and binding is cancelled first.

| Attempt | Expires after |
|---|---|
| Material or fixed token | 15 minutes. It is only used while the job starts |
| Renewable, check or discover | 2 hours |
| Renewable, read | 72 hours and 30 minutes, set with `CREDENTIAL_AUTHORITY_MAX_ATTEMPT_DURATION`. It must exceed the longest sync by 30 minutes, and the authority must allow it |

### 5.2 Filling the config

`ConnectorSecretsHydrator.hydrateConfig` is the single place that check, discover and sync already use. It gains one branch for account references, which never reach the usual secret stores.

Only the workload init container can collect them, and only for a source. Destinations and other callers, such as the direct job runner, fail with a clear error.

| Mode | Action |
|---|---|
| Material | Call `/v1/credentials/resolve`, write each part into its field |
| Fixed token | Call `/v1/credentials/token`, write the token into its field. Fail if the token could expire before the job's maximum duration |
| Renewable token | Write a fixed placeholder into the secret fields and create the attempt file |

Nested fields and several bindings in one source are supported, such as a database password plus an SSH key. A resolved part goes to exactly the field its reference occupies.

### 5.3 The attempt file

Renewable tokens need the attempt inside the connector container. The init container writes `managedCredentials.json` beside the connector config:

```json
{
  "version": 1,
  "oauth": {
    "token_url": "https://<authority>/v1/credentials/token",
    "tenant_id": "<uuid>",
    "workspace_id": "<uuid>",
    "client_id": "<attempt id>",
    "client_secret": "<attempt secret>",
    "expires_at": "<timestamp>",
    "ca_file": "<optional path>",
    "allow_http": "<true only if CREDENTIAL_AUTHORITY_ALLOW_HTTP is>"
  }
}
```

The launcher sets `AIRBYTE_MANAGED_CREDENTIALS_FILE` to its path when the source uses a connected account. The file itself exists only in renewable mode.

**Why a separate file and not a config field:** connectors validate the config against their own schema, may print parts of it, and can send the whole config back to be saved. A separate file avoids all three.

Version 1 allows one renewable credential per source. None of the 63 manifests defines two different renewable logins, so this covers all of them.

### 5.4 Ending an attempt

- Workload success, failure and cancellation all pass through the Workload API. Each settles any open attempts after the status is saved.
- Settlement failure never changes the job's result. A periodic task in `airbyte-cron` retries it, also while the feature is off.
- An attempt counts as ended only when a receipt from the authority says so, or its expiry has passed. "Not found" is not enough, because the request that opens it may still arrive.
- The request to end it uses the recorded identity, not the current settings, link or source.

### 5.5 Config sent back by connectors

Connectors can ask the platform to save an updated config. That config contains real values, so saving it would replace the reference with a copied secret.

`ConnectorConfigUpdater` therefore sets `preserveCredentialBindings` on its source update. The server then puts back every saved reference, whatever value arrived for it. Other changed fields are saved normally. This covers both callers: the sync orchestrator and the check/discover sidecar.

## 6. CDK: token renewal

### 6.1 Change

One new authenticator, plus one branch in `ModelToComponentFactory.create_oauth_authenticator`:

> If the attempt file is present and this authenticator uses a refresh token, build `ManagedOauth2Authenticator`. Otherwise do exactly what the CDK does today.

"Uses a refresh token" means the component sets `refresh_token` or `refresh_token_updater`, and does not use a profile assertion. Client-credentials logins and service accounts keep their current behaviour, because their secrets arrive as material.

`ManagedOauth2Authenticator` extends `AbstractOauth2Authenticator`. It keeps the existing locking, expiry check and refresh-after-401 handling, and replaces only how a token is fetched.

| It uses | It ignores |
|---|---|
| The token URL and attempt from the file | The manifest's token URL, client ID and secret |
| Standard `access_token` and `expires_in` | Custom token names, request bodies and headers |
| | Any saved access token or expiry date |

It never sends an updated config back to the platform.

### 6.2 Request and errors

The request is Account's existing contract: a form-encoded POST with `grant_type=client_credentials`, `client_id`, `client_secret`, `tenant_id` and `workspace_id`. No redirects are followed.

| Response | Behaviour |
|---|---|
| 200 | Use the token until `expires_in` |
| 200 without `expires_in` | Ask again after one hour |
| 429, 503, 504, network error | Retry with backoff for up to five minutes, then fail as a temporary error |
| 400, 401, 403 | Stop. Report that the account must be reconnected or the job's access ended |

The attempt secret and every token are added to the CDK's log filter before first use.

If a config contains the placeholder but the attempt file is missing, the authenticator fails with a clear message and does not contact the provider.

### 6.3 Shared runtime

A low-code connector image is the `source-declarative-manifest` base image plus its manifest and optional `components.py`. No connector is rebuilt. One image, built from the CDK fork, runs all of them.

`CREDENTIAL_AUTHORITY_RUNTIME_INVENTORY` lists the approved runtime releases, each with its CDK version and `sha256` digest, and the exact connector releases that may use an account. A connector release that is not listed cannot use an account. While the feature is on, the older `CREDENTIAL_AUTHORITY_RUNTIME_IMAGE` must be blank, or the server does not start.

For a source that renews tokens, the job's pod:

1. Runs a first init container on the **connector's own published image**, which copies its manifest unchanged. It stops the job, and says why, if the image has no manifest, has custom code in `components.py`, or was built with a CDK older than 7.0.0 or newer than the runtime's.
2. Runs the source on the shared runtime with the manifest mounted read-only.
3. Keeps the file that gives access to the account on a memory volume that only the source and Airbyte's init container mount.

Every other source, including manual ones for the same connector, keeps its upstream image and the connector definition does not change. The runtime can be newer than the CDK a connector was published with, so each one needs the regression check in section 10.

Python connectors are outside this hook. Each needs its own small change, or remains on manual setup.

## 7. Authority interface and fixture

The platform talks to one interface, `CredentialAuthority`.

| Operation | Purpose |
|---|---|
| `open` | Open an attempt from its identity, binding, secret digest and expiry. Returns a receipt |
| `end` | End an attempt as settled or cancelled. Returns a receipt with how it ended |
| `resolve` | Return material for an attempt |
| `token` | Return an access token for an attempt |

`resolve` and `token` use the wire contract in Account's `credential-token.v1.yaml`, so they do not change at integration. `open` and `settle` map to Account's existing gRPC calls, `EstablishCredentialUseAttempt` and `SettleCredentialUseAttempt`. The fixture serves its control operations over simple HTTP, and the Account adapter replaces them.

`CREDENTIAL_AUTHORITY_ADAPTER` selects the implementation by name. This repository contains only `fixture`. A deployment adds its own as a `CredentialAuthority` bean on the classpath of the server, the workload API and cron. They do not start if the named one is missing.

The digest is SHA-256 of the 32 random bytes, and the secret sent to `resolve` and `token` is those bytes in unpadded base64url.

The **fixture provider** is a small test service with fake data only:

- Fake bindings for each kind, including structured secrets.
- Token lifetimes that can be set to seconds.
- Faults on demand: 401, 403, 429, 503, 504, slow response, revoked mid-sync, missing `expires_in`.
- A fake provider API that rejects expired tokens and counts requests.
- A fake provider token URL that fails the test if a connector ever calls it.

It is a test module, is not in the Helm chart, and its image is not published.

## 8. Safety rules

1. **Known connectors only.** Custom connectors, Connector Builder projects and connectors with a user-supplied manifest cannot use account credentials. Their author could send a token anywhere.
2. **Image check.** Renewable mode runs only on the pinned shared runtime (section 6.3). The job is refused before start otherwise.
3. **Attached accounts only.** The authority opens an account only for the resource it is attached to.
4. **Server address.** Where a user can type the API host, the profile must limit it to the provider's domains. Databases are excluded: their host is a setting of the source, and changing it needs the account to be chosen again.
5. **No secret in logs, metrics, errors, workload records, database rows or images.**
6. **HTTPS by default.** `CREDENTIAL_AUTHORITY_ALLOW_HTTP`, off by default, also accepts `http://` addresses, for tests and private networks. A private certificate authority is supported through a certificate file on the server, which jobs receive when they start. Certificate checks cannot be disabled.
7. **Fail closed.** If the authority is unavailable at start, the job fails as a temporary error. It never falls back to an old secret.

As in Airbyte today, material secrets exist in the job's private config volume while the pod runs.

The network needs only encrypted traffic and a basic rule allowing job pods to reach the authority's data endpoints. Reaching the port grants nothing without a valid attempt.

The feature is controlled by `CREDENTIAL_AUTHORITY_ENABLED`, off by default. When off, Airbyte behaves exactly as it does now.

## 9. Account changes at integration

What Airbyte needs from Account, and where each point stands.

| ID | Change | State |
|---|---|---|
| A1 | Accept Airbyte as a caller | Airbyte has its own token. It may only open and end attempts, on accounts that Context attached |
| A2 | A policy without a connector image | Not needed. The image is part of Context's policy, and Airbyte never sends one |
| A3 | Require the needed scopes, and allow extra ones | Set in Context's policy |
| A4 | Support tokens with no expiry | Not done. A missing expiry is refused |
| A5 | Return structured secrets from `/v1/credentials/resolve` | Not done. Only API key, bearer token, and username and password |
| A6 | Describe an account | Dropped. Context knows which account it attached and what kind it is |
| A7 | Open an attempt for a source that is not saved yet | Works. The attempt names what the account is attached to, not the source |
| A8 | Allow the maximum sync length for connected accounts | Set for each policy |
| A9 | Run the credential listener outside development, over HTTPS | Not done. Development only |
| A10 | Map a check, discover and read from one source to one authorisation | Works. All three name the same attached resource |

Account's error codes, request format and token rules are otherwise kept.

## 10. Testing

| Level | What it proves |
|---|---|
| Platform unit | References, profiles, mapping, refusals, each delivery mode, mask on write-back |
| Platform integration | Migrations, open and settle through the Workload API, restart of the init container |
| CDK unit | Branch selection, renewal, one renewal under concurrency, each error in 6.2, log filtering |
| CDK regression | The full existing CDK test suite passes with the feature unused |
| Contract | The fixture and Account both pass the same tests built from `credential-token.v1.yaml` |
| End to end | A real Airbyte deployment in a local cluster, with the fixture |
| Live | Real providers, after Account integration, with test accounts |

End-to-end acceptance:

1. **Postgres:** check, discover and read with a login from the fixture. The saved source contains a reference only.
2. **Renewable OAuth:** a Gmail connector against the fake API, with tokens that expire at least three times in one sync. No records are lost or duplicated, and the provider token URL is never called.
3. **Rotating connector:** one of the 26, showing the saved config does not change after a sync.
4. **Session login:** one session-token connector on its unmodified upstream image.
5. **Account lost mid-sync:** the job stops without retrying. The message says to reconnect the account, both when it was disconnected at the authority and when the provider itself revoked access.
6. **Authority outage:** a two-minute outage during a sync recovers.
7. **Secret search:** known fake secrets do not appear in logs, the database, workload records or images.
8. **Feature off:** existing tests pass and behaviour is unchanged.

`tools/credential-fixture/README.md` says how to run 1, 2, 5, 6 and 7. Items 3 and 4 have no scenario yet.

## 11. Tasks

IDs are local to this document and need mapping to the ABF plan. Each task is one pull request unless noted.

### Phase 1: foundation

| ID | Task | Needs | Done when |
|---|---|---|---|
| F1 | Fixture provider and contract tests | – | It serves both data endpoints, the control operations and every fault in section 7 |
| P1 | `CredentialAuthority` interface, settings and feature switch | F1 | A client passes the contract tests against the fixture |
| P0 | Make the public source build outside Airbyte's private repository | – | The platform compiles |
| P2 | `account_workspace_mapping` and `credential_attempt` tables | – | Migrations pass on a new and an existing database |
| P3 | Profile catalogue, loader and generator from `advanced_auth` | – | Postgres and Gmail profiles load; an invalid profile stops startup |

### Phase 2: stored credentials, proven with Postgres

| ID | Task | Needs | Done when |
|---|---|---|---|
| P4 | `credentialBindings` on source create, update and check | P1, P2, P3 | References are saved, and every refusal in 4.2 is tested |
| P5 | Open and settle attempts in the Workload API, with the `airbyte-cron` retry | P1, P2 | Success, failure, cancellation and restart all settle correctly |
| P6 | Hydrator branch for material and fixed tokens | P4, P5 | Acceptance 1 and 4 pass |
| P7 | Keep references when a connector sends its config back | P6 | A test connector cannot replace a reference |

### Phase 3: renewable tokens, proven with Gmail

| ID | Task | Needs | Done when |
|---|---|---|---|
| C1 | `ManagedOauth2Authenticator` and factory branch | F1 | CDK tests in section 10 pass |
| C2 | Shared runtime image | C1 | Gmail runs on it with its published manifest unchanged |
| P8 | Attempt file, launcher variable and shared runtime in job pods | P5, P6 | A job without the shared runtime is refused before start |
| X1 | End-to-end proof | C2, P7, P8 | Acceptance 1 to 8 pass |

### Phase 4: Account integration

| ID | Task | Needs | Done when |
|---|---|---|---|
| A1–A10 | Account changes in section 9 (several pull requests) | – | Account passes the shared contract tests |
| P9 | Account adapter for the control operations | A1 | The Phase 3 proof passes with Account in place of the fixture |
| X2 | Live check with a Gmail test account and Postgres | P9, A3, A8, A9 | A sync outlasts at least one real token |

### Phase 5: rollout

| ID | Task | Needs | Done when |
|---|---|---|---|
| R1 | Profiles and scope documentation for the 63 connectors, in batches | X1 | Each has a profile and a fixture result |
| R2 | Profiles for the material connectors Cherragon needs first | X1 | Each has a profile and a result |
| R3 | Assess the 28 individual connectors, starting with **Google Drive and Salesforce** | X1 | Each has a chosen approach and an estimate |
| R4 | Credential picker in the Airbyte source form, if Cherragon's own product does not provide it | P4 | A user can choose a connected account |
| R5 | Retire manifest rewriting and the derived init image in Contexts | X2, R1, R2 | Existing forked sources are moved, then the code is removed |

F1, P2 and P3 can start together. C1 can run alongside all of Phase 2.

R5 must move existing sources first. Removing the forks before that would break syncs that work today, including Gmail and Postgres.

## 12. Open points

| # | Question | Default if not decided |
|---|---|---|
| 1 | Which connectors come first after Gmail and Postgres? | GitHub, HubSpot and Google Drive |
| 2 | Where does a user pick the connected account: Cherragon's product or Airbyte's form? | Cherragon's product, through the API; R4 is dropped |
| 3 | Who maintains the workspace mapping? | Set through an administrator API when a workspace is provisioned |

To confirm during implementation:

- Each connector works on CDK 7.53.0. That version is still subject to the joint ABF-00 review.
- Tokens given to Amazon Seller Partner must stay valid for more than a minute, because it can wait that long between choosing a token and using it. Reported by the CDK work, not yet checked through Airbyte.
- PayPal logs in with the user's own client ID and secret, so its profile should use stored secrets, not renewable tokens.
- In Airbyte's cloud deployment mode, the CDK blocks private addresses, which would include a private account service. Self-managed mode is not affected.
- The Elastic License 2.0 terms fit how Cherragon will offer this distribution. This needs a legal answer, not an engineering one.

## Appendix: code this design relies on

| Area | Location |
|---|---|
| Secret hydration used by all jobs | `airbyte-commons-worker/src/main/kotlin/io/airbyte/workers/hydration/ConnectorSecretsHydrator.kt` |
| Sync hydration | `airbyte-commons-worker/src/main/kotlin/io/airbyte/workers/ReplicationInputHydrator.kt` |
| Init container processors | `airbyte-workload-init-container/src/main/kotlin/input/` |
| File names and folders | `airbyte-commons-worker/src/main/kotlin/io/airbyte/workers/pod/FileConstants.kt` |
| Connector environment | `airbyte-workload-launcher/src/main/kotlin/pods/factories/RuntimeEnvVarFactory.kt` |
| Storage types and scopes | `airbyte-domain/models/src/main/kotlin/io/airbyte/domain/models/SecretStorage.kt` |
| Reference parsing | `airbyte-config/config-secrets/src/main/kotlin/secrets/SecretsHelpers.kt` |
| Coordinate checks | `airbyte-commons-server/src/main/kotlin/io/airbyte/commons/server/handlers/helpers/SecretCoordinateInputValidator.kt` |
| Source create and update | `airbyte-commons-server/src/main/kotlin/io/airbyte/commons/server/handlers/SourceHandler.kt` |
| Config sent back by connectors | `airbyte-commons-converters/src/main/kotlin/io/airbyte/commons/converters/ConnectorConfigUpdater.kt` |
| Workload status changes | `airbyte-workload-api-server/src/main/kotlin/io/airbyte/workload/api/WorkloadApi.kt` |
| CDK OAuth creation | `airbyte_cdk/sources/declarative/parsers/model_to_component_factory.py` |
| CDK token refresh | `airbyte_cdk/sources/streams/http/requests_native_auth/abstract_oauth.py` |
| Account data contract | `cherragon/crates/account-http/openapi/credential-token.v1.yaml` |
| Account control contract | `cherragon/libs/cherragon-protos/cherragon/v1/account/credential.proto` |
| Account policy | `cherragon/crates/account-engine/src/configs/managed_policy.rs` |
