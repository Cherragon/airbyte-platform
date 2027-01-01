# Independent cumulative review — ABR implementation

Date: 2027-01-01. **HOLD — source remediation submitted; not qualified.**
Reviewed Platform candidate `24915928aa9325e09ab9a86cb3cabbf9e6db4635` against
the approved spec/plan `b872caead7e770dd5d1266260dfaeaa82572a91a` and implementation base
`7e9ce940f5cef1556c37ad8a1356fa43b1c013ee`. All Platform #15–25 and Infra
#28/#29 were confirmed open draft and unmerged; the Platform stack is linear.
The original verification receipt is retained. The tested Platform revision
`1f2c06cc63b3fb47ef69cd247d5580de386b3888` differs from the candidate only in
VERIFICATION.md. Infra heads: #28 `52cee842982f8ff2d66dcfc7e9b46528077d07f6`,
#29 `4d8cffac3aa5a5896d6f5b6c3b3639a07d4fceff`; both independently based on
`f84060a6cf1bad64f4afd037f229d0deac8d21a5`. Their resource inventory additions
touch the same end-of-file location; combine both sections in the final
Infra integration candidate, without dropping either. A qualification-only Infra branch
`abr/cumulative-shared-qualification` was created at `93109dbecfee90dfb4f80af9a57f20cbef418b38` (both provisioning
scripts and combined inventory, no PR merge). Its four changed paths were verified
against the common base. Use this exact combination for preflight; it is not a
qualified deployment.

## Source findings and corrections in this follow-up

- ABR-R01: The shared profile validated structured S3 and DB values but
  allowed duplicate/overriding environment and Secret entries for the actual
  S3 endpoint, keys, region, internal bucket names and DB coordinates.
  The launcher merges global env_vars over its own entries, letting an
  unchecked global AIRBYTE_WORKLOAD_S3_SECRET_NAME override the verified
  separate jobs Secret. Preserve one authority for these bindings; disallow
  overrides and add negative render cases. Protect the data-plane Secret
  names/keys as well, reject inline data-plane credentials and require
  explicit job Secret names separate from the managed platform auth Secret.
- ABR-R02: DBNAME/VISIBILITY_DBNAME/SKIP_DB_CREATE and SQL_HOST_NAME/SQL_CA
  were validated only in Temporal extraEnv while global/component env_vars
  and secrets could supply duplicate entries later in the actual schema and
  server containers. Require those values through Temporal extraEnv only.
  Block conflicting cloud Temporal/Cloud SQL proxy modes.
- ABR-R03: Enabled flags alone did not require warm replicas; platform,
  launcher and bootloader accounts could collide. Require at least one
  replica for each warm role, four explicit distinct identities, and forbid
  an ordinary warm component from using the privileged hook/launcher or
  job identity. RBAC permissions still require live verification.
- ABR-R04: Candidate source removes literal storage credentials from the
  sidecar using workloadStorageSecretsEnvMap and from the orchestrator via
  orchestratorSecretsEnvMap. Add a native launcher regression asserting the
  two actual generated environment lists use the job Secret refs, not
  platform credential literals, and carry endpoint/path style. The actual
  pod-level credential exposure and native operations remain unqualified.

## Qualification ledger

| Package | Review evidence and open requirement |
|---|---|
| 00 | Source inventory and installed-artifact procedure reviewed; current deployment BOM/baseline not observed. |
| 01 | Separate platform DB and Temporal primary/visibility stores/Secrets; SQL script checks ownership and removes PUBLIC on new DBs. Must prove inverse isolation from existing peer DBs, PostgreSQL major compatibility (local declares 19), negotiated TLS, native migrations, pool budget, and PgBouncer semantics if used. No role grants executed. |
| 02 | Five private versioned bucket bootstrap, explicit SDK endpoint/path-style and scoped job refs. LocalStack runtime policy enforcement, AWS IAM, exact all-container S3 operations and Kotlin compilation open. Existing registry comparator images do not include modified code. |
| 03 | External-only Helm and access example (default deny jobs egress); follow-up hardens value guards. Site-specific egress allow rules, ingress/auth/credential authority, exact packaged render and admitted pod specs must pass. Do not apply default deny by itself to a shared installation. |
| 04 | Inventory and metric procedure exist; no measured sizing or peer service evidence. |
| 05 | Keep all seven warm roles, Temporal init/namespace setup and bootloader; no unsupported removals. Live maintenance/recovery equivalence pending. |
| 06 | Native resource fallback binding and operation runbook reviewed; measure actual pod resources and validate override/quick-job/admission bounds. |
| 07 | Opt-in resource quota, disabled by default. It cannot guarantee fairness or pre-claim queue bounds, and quota rejection is not an unschedulable Pod. Test actual autoscaler and 24h five-minute schedule. |
| 08 | Migration and security rehearsal procedure; installer's pod census is advisory, not a writer/admission fence. Verify live scoped fences, isolation, staged backup/restore, rollback and Contexts/Account/Notifications settlement. No existing state changed. |
| 09 | Independent synthetic economics tests pass; no billing, measured resources, or savings claim. |

## This review environment

GitHub connector read and compared exact revisions and source/contract files.
Direct Git ls-remote failed certificate validation. No Docker CLI or socket,
Helm, kubectl, psql, gradle or kubeconfig; postgres/localstack DNS aliases did
not resolve. Do not start substitute infra. No private cluster access or
site operator configuration; no shared resource or deployment touched.
Independently ran economics unittest subset (3/3), Python syntax check on
inventory and amended render tests, and bash -n on Infra #29 provisioning
script. Helm tests (including new negatives) and Kotlin launcher/storage
tests have **not** been run in this review environment. Original submitter's
Helm and offline results are historical evidence, not verification of the
follow-up. Re-run the original full matrix on the corrected revision with
approved dependencies and publish exact image/chart digests before admission.

No G1–G5 acceptance, merge, deployment, spend, provisioning, migration, or
retirement authorized by this record. Resolve existing development access,
use the cumulative Infra qualification branch, run the preflight and obtain actual baseline
before performing qualifying mutations against an approved isolated fixture.
