# Cloud validation receipt

Reviewed spec revision `b872caead7e770dd5d1266260dfaeaa82572a91a`. All review
branches are draft. No acceptance gate has been approved.

## Exact review revisions

| Package | Repository / PR | Head tested or reviewed in this receipt |
|---|---|---|
| 00 | [Platform #15](https://github.com/Cherragon/airbyte-platform/pull/15) | `4af3ba7fe98faf9d79358c79b0acaab5b491d663` |
| 01 | [Platform #16](https://github.com/Cherragon/airbyte-platform/pull/16) | `ccc6c0881419b21a3880d13df71f28ee7de24fc4` |
| 01 | [Infra #28](https://github.com/Cherragon/cherragon-infra/pull/28) | `52cee842982f8ff2d66dcfc7e9b46528077d07f6` |
| 02 | [Platform #17](https://github.com/Cherragon/airbyte-platform/pull/17) | `f80b46e0040b934ace9da8a155efa4ea2500a463` |
| 02 | [Infra #29](https://github.com/Cherragon/cherragon-infra/pull/29) | `4d8cffac3aa5a5896d6f5b6c3b3639a07d4fceff` |
| 03 | [Platform #18](https://github.com/Cherragon/airbyte-platform/pull/18) | `34a890e2d61b3ab5e02bee7b70737e4884bb6dc8` |
| 04 | [Platform #19](https://github.com/Cherragon/airbyte-platform/pull/19) | `4fcc00a5bd1d13096db77f45fd86360f0ff4138a` |
| 05 | [Platform #20](https://github.com/Cherragon/airbyte-platform/pull/20) | `c58a4346474dbd960e1410e6a6a1ddf55d52167c` |
| 06 | [Platform #21](https://github.com/Cherragon/airbyte-platform/pull/21) | `06d3700fccfc2ce2a88a34ee82dd73b2a3417e05` |
| 07 | [Platform #22](https://github.com/Cherragon/airbyte-platform/pull/22) | `451961d9c00250c398dc4fdd21a1227776a517a7` |
| 08 | [Platform #23](https://github.com/Cherragon/airbyte-platform/pull/23) | `39085e0e9da9b96a994ce0c73109cd7499312d9d` |
| 09 | [Platform #24](https://github.com/Cherragon/airbyte-platform/pull/24) | `b306ffcd93ab1bfc4ff8830d76f8bb3605e98346` |
| 03 cumulative guard verification | [Platform #25](https://github.com/Cherragon/airbyte-platform/pull/25) | Chart and application source tested at `1f2c06cc63b3fb47ef69cd247d5580de386b3888` |

Platform PRs are stacked on the reviewed specification branch. Infra PRs
are independently based on `f84060a6cf1bad64f4afd037f229d0deac8d21a5`.
Contexts remained at `b0c866aff6bebcc67f20058856a38648f0f1218a` and was read/tested.
CDK main source was verified at `8d80fd0dc46d18ce84bb2492a836f8f4d6e701a1`.
The checked-in Contexts catalogue fixture uses synthetic digests. Obtain the
installed runtime and connector pins together with the release-approved
inventory before comparing live behavior.

## Actual checks

| Check | Result |
|---|---|
| Source baseline `helm lint` and `helm template` at `7e9ce940f5cef1556c37ad8a1356fa43b1c013ee` | **PASS**. Seven ordinary Deployments, bootloader pre-install/upgrade hook, bundled DB and MinIO pre-install StatefulSets/Services, MinIO bucket hook and three RBAC/identity hooks. Default appVersion is dev. |
| `helm package charts/v2/airbyte` with Helm 3.18.6 | **PASS**. Local chart archive `airbyte-1.1.0.tgz`, SHA-256 `bf88acb6fdaee2b23604b9985ec545f22e2c77e8ae4febdf708c145ded9324ef`. This package is an offline candidate fixture. |
| `AIRBYTE_TEST_CHART=<archive> python3 -m unittest discover -s tools/cherragon/airbyte/shared/tests -v` | **PASS**, 8 tests, including both strict Helm lint and render profiles, native resource fallback, quota and cost checks. The profile tests show seven warm Deployments, separate jobs identity, bootloader and Temporal helpers, protected auth and no bundled DB/MinIO resources. |
| Existing `installation.sh render` plus Kubernetes 1.31 strict schemas | **PASS**, 18 local, 18 AWS, 18 quota (without sample ingress) and 9 access resources validated against [schema revision d1c4696](https://github.com/yannh/kubernetes-json-schema/tree/d1c4696e4196b30341bd6831f1eaead0585ce936/v1.31.0-standalone-strict). This validates rendered objects, not admission policy or capabilities of a live Kubernetes API. |
| `docker compose --env-file cherragon/v1/.env.example -f cherragon/v1/docker-compose.yml config --quiet`, with the existing DeepFlow sample environment in the isolated checkout | **PASS**. Compose ran in config-only mode. |
| `bash -n cherragon/v1/localstack/provision-airbyte.sh`; pglast 8.9 parse of PostgreSQL provisioning | **PASS**. Eight SQL statements and one PL/pgSQL block parsed; psql metacommands are excluded. No SQL or object writes executed. |
| Contexts `python3 -m unittest discover -s scripts/connector-catalogue/tests -v` and Platform `python3 -m unittest discover -s tools/cherragon/airbyte -p test_notifications.py -v` | **PASS**, 10 and 3 tests respectively. |
| Read-only registry lookups via `docker buildx imagetools inspect` | **PASS** for the published [comparator images](comparator-images.json), upstream Manifest Server/Temporal and MinIO fixture. These tags do not contain the new Kotlin changes. The installed artifact sets and chart test-hook image remain unverified. |
| Gradle 9.4.1 `:oss:airbyte-commons-storage:check` | **BLOCKED before compilation**. The wrapper hostname was unreachable in the JVM. A manual distribution and explicit proxy reached Gradle configuration, which failed resolving `io.airbyte.gradle.jvm:0.79.0`. The Cloud proxy returned HTTP 403 for the required Airbyte artifact host. The allowlist confirmation did not complete; settings did not change. The private chart `via` generator was unavailable. Generator inputs and checked-in templates were edited together and verified by packaged render. |

## Later checks, 2 January 2027

These replace the blocked Gradle row above. They ran on a Mac with Docker, not on AWS.

| Check | Result |
|---|---|
| `S3StorageConfigTest` with Gradle on JDK 21 | **PASS**. With blank keys the S3 client reads the credential address and token file that EKS Pod Identity provides, and signs with the session token. The test uses a local HTTP server, not the real agent. |
| `EnvVarConfigBeanFactoryTest` with Gradle on JDK 21 | **PASS**. Job Pods get the workload storage Secret, not the platform one. |
| Chart tests with strict lint and both profiles | **PASS**, 9 tests. The `aws` profile now uses a role for the platform and keeps a separate Secret for job Pods. |
| Temporal 1.30.8 setup and server on a disposable PostgreSQL 19 | **PASS**. Verified TLS, only the Temporal login, setup repeated, workflows started. |

Not covered: the Airbyte migrations on PostgreSQL 19, a full install, connector jobs,
and the real Pod Identity agent.

## Live tests requiring a site

`docker network inspect cherragon` returned “network cherragon not found”
and `docker ps` showed no services. There was no authorized private deployment
for direct probe, approved private AWS IaC or site telemetry. Restore access to
the existing non-production fixture and dependency endpoints to execute the
package-specific procedures. Collect actual image/site/region evidence and
Airbyte Gradle checks before testing the candidate. Keep qualified warm sizing,
admission, PgBouncer, AWS provisioning, migration and economics undecided until
their associated evidence is signed off. The work does not authorize a cluster
installation, schedule activation, resource purchase or merge.
