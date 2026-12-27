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
