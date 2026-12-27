# Managed connector credentials and runtime

Status: connection-owner admission supersedes the standalone workspace authorization design.
See [delegated credential admission](delegated-credential-admission.md) for the normative
source, workload, control and data-plane contracts.

## Responsibilities

- The connection owner authorizes the specific knowledge connection and credential groups,
  attaches existing binding references to a published source, admits actual CHECK/DISCOVER/READ
  workloads and settles their attempts on terminal outcome.
- Account owns connected accounts, secret material, token issuance and revocation. Airbyte never
  stores provider refresh tokens, lists credentials or grants itself access.
- Airbyte stores reference coordinates plus correlation metadata, verifies the persisted source,
  exact approved connector/runtime release and manifest, requests a batch receipt from the owner,
  and passes the admitted attempt to its trusted init and CDK.
- Ordinary nonmanaged connectors remain unaffected. No per-source image rebuild or manifest patch
  is required for qualified declarative sources. Native material uses the approved original image;
  eligible renewable token connectors use the approved common runtime with the untouched manifest.
- Connector profiles map credential parts to connector fields, pin allowed values and required public
  fields, and are tied to exact release approvals. Profiles are compatibility metadata, not access grants.
  Only one renewable credential is supported per source. Unsupported custom authentication, unqualified
  releases, fixed-token delivery and managed Builder reads fail closed until separately supported.

## Native JSON material

Account PR [#148](https://github.com/Cherragon/cherragon-accounts/pull/148) extends the
private `POST /v1/credentials/resolve` contract. A qualified MATERIAL profile with
`kind: api_key` and an OBJECT destination field makes the platform's per-attempt
receipt specify `materialValueFormat: JSON_OBJECT`. The initializer adds
`"value_format": "json_object"` to the existing attempt-authenticated request.
Account must return `{"kind":"api_key","value":{...}}`. The initializer refuses a
wrong kind, string, array, missing or null value without retrying as native.
The reserved part `value` remains the entire credential; approved field
mappings determine where it is placed. The initializer resolves each binding
once, not once per field.

For a JSON_STRING-only profile, the native request remains unchanged and the
initializer retains the original valid JSON string, including its escapes.
For a native object containing other named parts (e.g. username/password),
the native request and approved per-field type mapping remain unchanged.
OAuth/renewable-token requests and the CDK token descriptor do not change.
A service-account document remains static Account-owned material; the original
connector/SDK obtains and renews its provider access tokens as needed.

### Qualification and source validation

A profile with OBJECT fields supplies a nonsecret, schema-valid example at
each corresponding pointer in `materialValidationValues`. These examples are
part of the profile's exact approved revision and used only for connector
schema validation (create, update and persisted draft check). Never use live
credential material in these examples. The validated example is not persisted
or passed to a workload; neither the saved reference nor the public string
mask changes. The ordinary schema validator still validates all public fields.
Existing profiles without object fields omit the new map from their serialized
representation, preserving the existing approval revisions.

A new service-account connector release still needs a qualified profile,
an exact inventory approval, and the same owner-approved profile revision in
Contexts. No change to the Contexts reference or authorization request is
required. No actual service-account connector has been independently approved
by this change. Account's JSON-object response support must be available
before enabling these profiles, and the workload server and initializer must
be rolled out as a matched version. A rejected request does not fall back to
a different credential representation or provider login.

## Acceptance and remaining work

Source configuration never contains provider material at rest. Init collects material from Account
or writes the scoped token descriptor; the CDK checks receipt identity and refuses fallback to provider
refresh. The owner alone controls expiry, revocation, retry admission and settlement. The control
endpoint receives only correlation, runtime evidence and digests. Native material must remain isolated
to the intended workload at deployment.

Run the delegated protocol fixture and focused platform/CDK tests, then validate deployed CHECK,
DISCOVER, READ, exact retry replay, outage, disconnect/revocation, secret isolation and settlement with
the real connection owner and Account. The fixture simulates the owner using separately observed
workloads; it is not an independent production authority. No live integration or connector-wide
qualification is implied by the implementation.

Future work: automate connector qualification and profile generation, platform quota management,
event-driven synchronization, direct ingestion streaming; see the fork backlog. Deployment
hardening and rollout remain separate.
