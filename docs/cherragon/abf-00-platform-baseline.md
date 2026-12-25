# ABF-00-P: Airbyte platform baseline

Plan: ABF-PLAN-01, revision 0.6, section 2.1. Recorded 2026-12-25.
Status: proposed. ABF-01-P must not start until the joint ABF-00 baseline is approved.
Machine-readable companion: [abf-00-platform-inputs.json](abf-00-platform-inputs.json). It holds the full digests, per-platform digests and module graph.

## 1. Summary

| Item | Finding |
|---|---|
| Latest stable self-managed release | **2.6.1**, released 2026-12-14 |
| Public source for 2.6.1 | **None found.** Exact release-to-source provenance is unavailable |
| Proposed source | `63d665f6442d2b821fe3ed2a33b209c1b4132da3`, the assigned base and the current upstream `main` |
| What that source is | Closest public revision found, between 2.5.0 and 2.6.0. **It is not 2.6.1 and must not be labelled as such** |
| Does it build as published? | **No.** Plugin versions are missing and one build script does not compile (B1) |
| CDK version in this source | 7.28.2. The 2.6.1 chart uses Manifest Server 7.50.1 |
| Licence | Elastic License 2.0. Needs legal review before any hosted use |

Three decisions are needed from the reviewers:

1. Accept a base commit that falls inside the upstream CI compromise window, after an independent review, or fall back to `1602d556e5` (section 3).
2. Approve one CDK version for both repositories. ABF-00-P and ABF-00-C jointly propose 7.53.0, with 7.50.4 as the fallback (section 7).
3. Confirm the intended use is allowed under Elastic License 2.0 (section 9).

## 2. Source and release references

### Fork ancestry

- `Cherragon/airbyte-platform` is a public GitHub fork of `airbytehq/airbyte-platform`.
- Fork `main`, `feat/abf-standalone-foundation` and upstream `main` all pointed at the base SHA when checked.
- Newest public platform tag: `v2.0.0` (`c46502e96e66083687b15861e05fe8777a9afb59`, 2025-10-15). It is an ancestor of the base, as are `v1.6.0`, `v1.7.0` and `v1.8.0`.
- Upstream release branches stop at `release/2.1.0`. There are no public tags for 2.1 to 2.6.1.
- Upstream `main` has not advanced since the base commit (2026-11-16, 21:05 PT).

### Release 2.6.1

| Artifact | Reference |
|---|---|
| Release notes | [v-2.6.md](https://github.com/airbytehq/airbyte/blob/master/docs/release_notes/self-managed/v-2.6.md) |
| Chart repository | `https://airbytehq.github.io/charts` |
| Chart package commit | `airbytehq/charts` at `3adb52e62e3531c4ab4430758f09e0f9042fb664` |
| `airbyte` chart 2.6.1, appVersion 2.6.1 | sha256 `45a916f8fc53a99557157fa420e0c47b689af24ae20072e8443ad24936b5096a` |
| `airbyte-data-plane` chart 2.6.1 | sha256 `28072e0c635049ff1c0e07d9238f6ce052b29a82fb95e14ba8b23858c3dcc0cc` |
| `airbyte/server:2.6.1` | `sha256:f3ef32bb6cf413df65b16bec545454939cc9b01f9484c242975fa7fec49cd32f` |

Digests for the other images are in section 5 and the JSON file.

### Why provenance is unavailable

- No public tag, branch or release names 2.6.1.
- The image `io.airbyte.git-revision` label (`04e0cf927a`) is inherited from the base Java image. It does not identify the platform source.
- Docker Hub also has `build-<sha>-…-master` tags. Those SHAs are not in the public repository, and none of the digests match the release tags.

### Evidence for the proposed source

The application layer of `airbyte/bootloader:2.6.1` was compared with the base source:

- All Flyway migrations are identical. The last ones are `V2_1_0_051` (configs) and `V2_1_0_003` (jobs).
- The bundled connector registry and all 306 `airbyte-config/init` resources are identical.
- 2.6.1 removes `/v1/connector_builder_assist/warm` and the deprecated webhook `executionUrl` and `executionBody` fields from the API.
- 2.6.1 adds webhook destination policy classes (`WebhookDestinationPolicy`, `PublicOnlyDns` and others) and `OAuthTokenRequestValidator`.
- 2.6.1 omits `ExecutionAuthorizationMetadata` and its repository, and one Customer.io template.

**Limits of this evidence.** It compares file names and resources for the modules bundled in the bootloader. It does not compare bytecode, and it does not cover modules that only the server or launcher use.

### What the proposed source lacks compared with 2.6.1

These are from the 2.6 release notes and the comparison above. Each needs its own fix in a later task, or an upstream source release:

- Security fixes, including the one listed as Java4Shell, CVE-2026-114938.
- Outbound webhook restrictions and OAuth token request validation.
- Instance setup rerun hardening and the Shopify expiring token fix (2.6.1).
- Base Java image 3.3.19 (the source has 3.3.18) and Keycloak 26.8.2 (the source has 26.7.3).
- Chart hardening, including a dedicated service account without a token for Manifest Server.

## 3. Upstream security incident

Upstream published an [advisory](https://airbyte.com/blog/advisory-for-open-source) and an [incident report](https://airbyte.com/blog/what-happened-in-november). According to them:

- An attacker had access to Airbyte's CI from about 11:00 PT on 2026-11-16 until about 04:45 PT on 2026-11-17.
- On 2026-11-25, tampered Docker Hub images were served from 07:02 to 10:53 PT. They covered platform **2.5.0** and nine connectors. Clean replacements were in place by 13:40 PT.

Effect on this baseline:

- **The base commit was made inside the access window.** The last commit before it is `1602d556e574b9bd60732a2828432d0a3343abd4`. Fourteen first-parent commits separate the two (173 files).
- A targeted check of those commits found none of the published indicators and no suspicious downloads, lockfile, wrapper or Dockerfile changes. **This was not a full audit.**
- The bundled registry pins three connector tags that were tampered with and later replaced: `source-mysql:3.53.10`, `destination-postgres:3.0.24` and `destination-redshift:4.0.13`.

Proposed handling:

1. Have someone independent review `1602d556e5..63d665f644` before ABF-01-P merges anything. If it cannot be cleared, use `1602d556e5`, which loses the manifest-only check feature.
2. Pin every external image by digest.
3. Do not use platform 2.5.0 images, or registry mirrors and node caches filled on 2026-11-25.

## 4. Build requirements

| Tool | Version | Source |
|---|---|---|
| Gradle | 9.4.1 | Wrapper |
| JDK | 21 (Corretto in CI) | Plugin toolchain, base image |
| Node | 22.23.4 | `airbyte-webapp/.nvmrc`; Gradle downloads it |
| pnpm | 8.6.12 | `airbyte-webapp/package.json` |
| Python | 3.10.14 | `.python-version` |
| Docker | With buildx | Image tasks |
| Other | git, jq, curl, bash | Build scripts |
| Memory | 8 GB Gradle heap | `gradle.properties` |

The stack is Kotlin 2.2.21 and Micronaut 4.10.10. There are 69 Gradle modules. Their dependencies are in the JSON file under `modules`.

**Network access at build time:** `services.gradle.org`, `plugins.gradle.org`, Maven Central, `airbyte.mycloudrepo.io` (public path), `oss.sonatype.org`, `nodejs.org`, npm, PyPI (CDK sdist), `raw.githubusercontent.com` (CDK OpenAPI file), `connectors.airbyte.com`, `connectors.airbyte.ai` and Docker Hub. The connector registry downloads are not versioned, so two builds of one commit can differ.

## 5. Component-to-image inventory

"Default" means the chart renders the image with default values. Build each with `./gradlew <module>:dockerBuildImage`.

| Image | Gradle module | Default | 2.6.1 digest (`sha256:`) |
|---|---|---|---|
| `airbyte/server` (includes the webapp) | `:oss:airbyte-server` | Yes | `f3ef32bb6cf413df65b16bec545454939cc9b01f9484c242975fa7fec49cd32f` |
| `airbyte/worker` | `:oss:airbyte-workers` | Yes | `238a5c23adba6276a3f694bfb63fa5e7d726c34ef0b10d8f0d7d34f31c2b5f8e` |
| `airbyte/cron` | `:oss:airbyte-cron` | Yes | `c6dada2aae77d65e2247f2bac2d0d47e4b936d89f71a89a78a9403592339333c` |
| `airbyte/bootloader` | `:oss:airbyte-bootloader` | Yes | `87d4951dbcf6376121dcf719ff6f666baf1ce27fd62d49eefb7eec1e10c1cc64` |
| `airbyte/workload-launcher` | `:oss:airbyte-workload-launcher` | Yes | `d2a71dcfbe3e4033308e14ecdee1a299f57984fa0f61f1745a7bd77c2212cc2b` |
| `airbyte/workload-api-server` | `:oss:airbyte-workload-api-server` | Yes | `a86522361dfbe358510d176faaff14ee58062aea88b94a53fec03216c5b9979a` |
| `airbyte/container-orchestrator` | `:oss:airbyte-container-orchestrator` | Yes, job pod | `ceb3f5a7fa7e1c77bb559a4ba66953b9f86754497204df550aff463ed2042c1e` |
| `airbyte/connector-sidecar` | `:oss:airbyte-connector-sidecar` | Yes, job pod | `a739183f3c607121e7fe20ac24ca8950cfa54565f4466895e22f66c3c9ed4813` |
| `airbyte/workload-init-container` | `:oss:airbyte-workload-init-container` | Yes, job pod | `d935625624c71f63d5482a551f4a7730c02543a816a83296ea9462cfd34cee41` |
| `airbyte/async-profiler` | `:oss:airbyte-async-profiler` | Configured, on demand | `a849d98480293f6945ae587e4c6fb2e9b2f79c0741130823bcd8ca13d7ad51d9` |
| `airbyte/db` (PostgreSQL 13) | `:oss:airbyte-db:db-lib` | Yes | `6d8f51890f4a25a9969079bde0d1b119c85b2f9c1ed58973bad6fbb59a970f03` |
| `airbyte/keycloak` | `:oss:airbyte-keycloak` | No | `4d6b69cf405d8b5b81e68651fe4772394f64d843547e266701a51debe8dfc17c` |
| `airbyte/direct-job-runner` | `:oss:airbyte-direct-job-runner` | No | `a18e435b5e80d28cb84dce981ca0c95d5a9d7b08f8648e37b2fcbc855dcfa9e2` |
| `airbyte/connector-rollout-worker` | `:oss:airbyte-connector-rollout-worker` | No | `9d68123a7c2dd4668eaeca83469201293f66f78b182155f389df114d497d302d` |
| `airbyte/connector-rollout-client` | `:oss:airbyte-connector-rollout-client` | No, CLI | `4ddb84f38efb19a854768868dbaab0edb282905245e94f08cdeaea1c7e79fb50` |
| `airbyte/metrics-reporter` | `:oss:airbyte-metrics:reporter` | No | `d18ce9252a3e794feaeb40d342829561cbfb4e6be0bf8b2dd7c1b346c9e3a91c` |
| `airbyte/featureflag-server` | `:oss:airbyte-featureflag-server` | No | Not publicly readable |

### Images not built from this repository

| Image | Use | Digest (`sha256:`) |
|---|---|---|
| `airbyte/airbyte-base-java-image:3.3` (now 3.3.19) | Base of every JVM image; source is in `airbyte-base-java-image` | `0737e78fa6038669f64eb1ba67971ee9f3f22f0b201a3f186a4ce770beafca99` |
| `airbyte/manifest-server:7.28.2` | Default; built from the CDK repository | `deec511b51c35f8bb304223b42f46b9cff67bd3b19f11e2f0e298f8dfaa0cd3a` |
| `airbyte/source-declarative-manifest` | Runtime for low-code connectors; built from the CDK repository | See section 7 |
| `temporalio/server:1.30.8` | Default | `54c59485b185ad787061f9a2ed72bd31c8efeae2d4144c61f22873df52c3c781` |
| `temporalio/admin-tools:1.30.8` | Default | `22d417fd0d541da6b18486912a546b3203f516f0bf9f8b2f27611506fca2507c` |
| `airbyte/minio:RELEASE.2023-11-20T22-40-07Z` | Default | `fdae972eaf0e84c1305c2be0bf656bc05ba47c42bb39d9e7abbd022357ed1c02` |
| `airbyte/mirrored-keycloak:26.7.3` | Base of the Keycloak image | `ff4257d0d64efbe99ed1ddfaf07765cc3c36dc7518bf8324d41961327f441c54` |
| `postgres:13-alpine` | Base of the database image | `fb9065b6e3e213bdc07edd372a5b2a26245840b7fb65d1fd8b6700106d51805c` |
| `airbyte/utils` | Chart's Helm test pod only | No `2.6.1` tag exists |

The base Java image also downloads the latest Datadog agent from an unversioned URL, so rebuilding it is not reproducible.

### Helm chart

- Source is `charts/v2/airbyte` and `charts/v2/airbyte-data-plane`. Neither has chart dependencies.
- The in-repository chart differs only slightly from the published 2.6.1 chart.
- `global.image.tag` sets the platform image tag. `global.version` separately sets `AIRBYTE_VERSION`. **Set both**; otherwise the platform reports `dev`.
- `global.image.registry` is added to every image, including third-party ones, so a private registry must mirror them all.
- A digest can be pinned by writing `tag@sha256:…` as the tag. This renders correctly.
- Telemetry defaults to `segment`. Use `logging`.
- Upstream's chart publishing uses a private tool, so ABF-01 should use `helm package` directly.

## 6. Build and deployment commands

**None of the image build or deployment commands below has been run to completion.** Section 11 says exactly what was run. They need fix B1 first.

These two edits belong to ABF-01-P and are not part of this change. First, add the missing versions to `settings.gradle.kts`:

```kotlin
pluginManagement {
  plugins {
    id("com.dorongold.task-tree") version "2.1.1"
    listOf("jvm", "jvm.app", "jvm.lib", "docker", "publish", "kube-reload")
      .forEach { id("io.airbyte.gradle.$it") version "0.79.0" }
    id("com.github.eirnym.js2p") version "1.0"
    id("org.openapi.generator") version "7.10.0"
    id("org.jetbrains.kotlin.plugin.allopen") version "2.2.21"
  }
  // existing repositories block stays unchanged
}
```

Then fix line 95 of `airbyte-api/server-api/build.gradle.kts`. The plugins bring in SnakeYAML 2.x, which no longer has the no-argument constructors used there:

```kotlin
Yaml(Constructor(org.yaml.snakeyaml.LoaderOptions()), Representer(DumperOptions()), /* rest unchanged */)
```

Compile and test (needs Docker, because the database tests use Testcontainers):

```bash
./gradlew --no-scan check
```

Build one image into the local Docker engine:

```bash
./gradlew --no-scan :oss:airbyte-server:dockerBuildImage -Pdocker.tag=2.5.1-cherragon.1
```

Build everything, including all images:

```bash
./gradlew --no-scan assemble -Pdocker.tag=2.5.1-cherragon.1
```

Things to know:

- **Docker is needed even to compile.** Database code generation (`airbyte-db/jooq`) starts a PostgreSQL container. `assemble` also builds the images.
- Until the review in section 3 is done, build on a disposable machine. Giving a build access to a Docker engine gives it control of that host.
- **Do not pass `-Pdocker.publish` or `-Pdocker.registry`.** The first pushes. The second switches the output to a registry push unless `-Pdocker.output=type=docker` is also given.
- The `airbyte/` image namespace is hard-coded in the plugin. ABF-01-P must retag images or replace the task to use a Cherragon name.
- `2.5.1-cherragon.1` is a placeholder. The version must be valid semver, because connector compatibility checks are skipped otherwise. ABF-01-P should choose one that cannot be mistaken for an upstream release.
- Base images can be pinned with the build arguments listed per image in the JSON file (`-Pdocker.buildArgs.<NAME>=<value>`, taken from the plugin source and not tested).

## 7. CDK compatibility requirements

These findings were shared with the ABF-00-C implementer on 2026-12-25, and both tasks propose the same target. Results marked "ABF-00-C" were reported by that task and were not repeated here.

| | This source | 2.6.1 chart | Fallback | Proposed target |
|---|---|---|---|---|
| Version | 7.28.2 | 7.50.1 | 7.50.4 | **7.53.0** |
| Source commit | `9cc7b80fe43dead1d3159261405642eeb58a8ec0` | `9b547097da5e8c1eb3fefee4aceafa98cd7f2d39` | `0cda4f1454e83d11abb563013688aa523b7b7922` | `e47853c69dda434e0e0e398dd79705aed3b4cbd4` |
| Python | >=3.10,<3.14 | Not checked | >=3.11,<3.15 | >=3.11,<3.15 |

| Image | Version | Digest (`sha256:`) |
|---|---|---|
| `airbyte/manifest-server` | 7.28.2 | `deec511b51c35f8bb304223b42f46b9cff67bd3b19f11e2f0e298f8dfaa0cd3a` |
| | 7.50.1 | `b8ed8c7f2839e9b756bd9bd6ada6d3301999e33c25f1851cea26591823b348db` |
| | 7.50.4 | `e8aabcb1ba704bddb07506f0e2b244d47c536a6a43ffd9f05bda7ec3ab2d1ea1` |
| | 7.53.0 | `592e25175ecf4336860e3ee27e8f0d87f58a37dcac4de790a66240911cfd3d83` |
| `airbyte/source-declarative-manifest` | 7.28.2 | `f30cf2745046c06dd1e903742d835d13faea085354690679d06cab083d5a63c7` |
| | 7.50.4 | `930fbcd5580bc48388c048922a66dfd5c7170f4ee4ca5c01a99506d17652737e` |
| | 7.53.0 | `822aa650fe143876f56bf4f5ad3d93526b9fe89c1016b3e3444f7951111f5e99` |

**Source of 7.50.1.** It has no git tag, PyPI release or runtime image, but its source is identified. All 496 `airbyte_cdk/` files of commit `9b547097da` match the arm64 image by content hash. ABF-00-C reported the same result, including `poetry.lock` and `pyproject.toml`.

**Why 7.53.0.** Its Manifest Server API file is identical to 7.50.4's, and it includes later security fixes for the JSON library, `nltk` and `pyjwt` (ABF-00-C). It is also the assigned base of the CDK fork.

Requirements:

1. **Change all three pins together:** `airbyte-connector-builder-resources/CDK_VERSION`, `airbyte-api/manifest-server-api/build.gradle.kts`, and `manifestServer.image.tag` in the chart.
2. **API contract.** The platform calls resolve, full resolve, test read, check, capabilities and `/health` on port 8080. The OpenAPI changes from 7.28.2 look additive. ABF-00-C reports that resolve, full resolve, test read, check, discover and capabilities passed live on 7.28.2, 7.50.4 and 7.53.0. The generated Kotlin client does change: some `Any` fields become `Map<String, Any>`. **The platform has not been compiled against it.**
3. **Declarative schema.** The schema changes look additive, and no existing field was found to be tightened. Two runtime changes still need a regression run of existing manifests. CDK commit `6673dd67` changes how offset and page increment pagination advance. A cursor pagination stop condition that reads `page_size` is now rejected if the strategy does not declare one. ABF-00-C reports that 10 of the 513 manifest-only connectors in the bundled registry fail the 7.28.2 schema. Only `braze` 0.4.20 fails on 7.50.4 and 7.53.0. This affects Manifest Server and the Builder, not syncs that use the connector's own image.
4. **Authentication.** The platform signs HS256 tokens with `AB_JWT_SIGNATURE_SECRET` and sends `sub`, `typ` and `exp`, but no `aud`.
   - 7.50.4 and later accept this by default (confirmed live by ABF-00-C). Leave `AB_MANIFEST_SERVER_JWT_REQUIRE_AUDIENCE` off until the platform sends `aud`.
   - With no secret, 7.50.4 and later return 503, while `/health` still returns 200, so probes will not catch it. Version 7.28.2 allowed every request.
   - An invalid manifest now returns a generic error instead of the validation text (ABF-00-C), so the Builder loses that message.
5. **Plain `X.Y.Z` versions.** A tag such as `7.53.0-cherragon.1`, or one with a digest, disables the direct job runner's Manifest Server check path. Runtime image discovery ignores suffixed tags too.
   - That path also needs the server to have the same CDK major as the connector and a version at least as new. With 7.28.2, 448 of the 468 bundled CDK 7 manifest-only connectors are too new and fall back to separate pods. With 7.53.0, none are too new; the newest uses 7.48.0. The runner is off by default in the chart, and its other conditions were not checked per connector.
6. **Runtime image.** `airbyte/source-declarative-manifest` is hard-coded, with one version per CDK major.
   - By default a cron job picks the newest version from Docker Hub, so the runtime can change without a deployment.
   - Local seeding has versions only for majors 0 to 4, so it does not support CDK 7 manifests.
   - A pinned or Cherragon-built runtime therefore needs a platform change in a later task.
   - Older majors are still in use. Of the 513 bundled manifest-only connectors, 42 are built on CDK 6 runtime images and 3 on CDK 5. A single Cherragon 7.x build does not replace those, so keep the upstream images available, pinned by digest.
7. **Injected configuration.** Keep `__injected_declarative_manifest`, `__injected_components_py` and `__injected_components_py_checksums`.
8. **Protocol.** The platform library is 0.19.0 and supports protocol 0.0.0 to 0.3.0.

## 8. Proposed standalone test environment

Do not use `abctl` on a machine that might already have Airbyte. Version 0.30.4 always uses the cluster name `airbyte-abctl` and the same namespace, so it would act on an existing installation. It is suitable only on a clean, disposable machine, using `--chart` or `--chart-version` with `--values`.

Use a separate kind cluster with its own name, kubeconfig, namespace and port instead:

- Cluster `cherragon-abf`, namespace `airbyte-abf`, local port 8011.
- Bundled PostgreSQL, MinIO and Temporal, with no external services or shared credentials.
- Images loaded straight into the cluster. Nothing is published.
- About 4 CPUs and 8 GB of memory as a starting estimate, not measured. Chart volumes default to 500 MB, which is only enough for small tests.

Save as `values-abf.yaml`. It was checked with `helm template`:

```yaml
global:
  version: 2.5.1-cherragon.1
  airbyteUrl: http://localhost:8011
  image:
    tag: 2.5.1-cherragon.1
  connectorRegistry:
    seedProvider: LOCAL
  tracking:
    enabled: true
    strategy: logging
manifestServer:
  image:
    tag: "7.28.2@sha256:deec511b51c35f8bb304223b42f46b9cff67bd3b19f11e2f0e298f8dfaa0cd3a"
```

`LOCAL` keeps the connector list fixed. For the low-code test, switch `seedProvider` to `remote` and record the runtime version chosen, because of requirement 6 above.

```bash
kind create cluster --name cherragon-abf --kubeconfig ./abf.kubeconfig
```

Load each default image from section 5 this way:

```bash
kind load docker-image airbyte/server:2.5.1-cherragon.1 --name cherragon-abf
```

```bash
helm install abf charts/v2/airbyte --kubeconfig ./abf.kubeconfig --namespace airbyte-abf --create-namespace --values values-abf.yaml --timeout 20m
```

```bash
kubectl --kubeconfig ./abf.kubeconfig -n airbyte-abf port-forward svc/abf-airbyte-server-svc 8011:8001
```

Remove it all with:

```bash
kind delete cluster --name cherragon-abf --kubeconfig ./abf.kubeconfig
```

### Test connectors

| Step | Source | Destination | What it proves |
|---|---|---|---|
| 1 | `source-faker:7.2.3` | `destination-dev-null:0.9.9` | Check, discover and sync, with no credentials |
| 2 | `source-postgres:3.8.13` | `destination-postgres:3.0.26` | Real data, incremental state, and a retry, against throwaway databases |
| 3 | `source-pokeapi:0.3.79` | `destination-dev-null:0.9.9` | Manifest Server and the low-code runtime |

Digests are in the JSON file. Before changing any code, run the same steps on the published 2.6.1 chart and images in a second disposable cluster, so later failures can be compared with upstream behaviour.

## 9. Licensing, attribution and distribution

This is an engineering record, not legal advice.

| Component | Licence |
|---|---|
| Platform | Elastic License 2.0 |
| `airbyte-json-validation` | MIT |
| Published charts | Elastic License 2.0, by chart annotation; the chart repository has no licence file GitHub recognises |
| Python CDK, `abctl` | MIT |
| Connectors in the bundled registry | 600 Elastic License 2.0, 40 MIT, 6 Airbyte Enterprise |

Under Elastic License 2.0:

- The software may not be offered to third parties as a hosted or managed service that gives them access to a substantial set of its features.
- Licence key functionality may not be removed or bypassed. In this repository that includes `LicenseEntitlementChecker`.
- Licence, copyright and other notices must stay. Recipients must get the terms, and modified copies must carry a prominent notice saying so.
- Trademark use is limited by law. Hard-coded `airbyte/` image names and Airbyte branding need a decision before anything is distributed.

**Needed before distribution or hosted use:**

1. Legal review of the planned Cherragon use. Offering this platform to customers may be the restricted hosted-service case.
2. Exclude the six Airbyte Enterprise connectors unless Cherragon has a licence.
3. A full third-party licence scan of the built images. It has not been done. MinIO, Temporal, PostgreSQL, Keycloak and the Datadog agent need explicit entries.

## 10. Blockers and proposed resolutions

| ID | Blocker | Proposed resolution | Owner |
|---|---|---|---|
| B1 | The published source does not configure. The root build and `airbyte-server` use plugins with no version, because upstream keeps versions in its private repository. After that, the `server-api` build script fails to compile against SnakeYAML 2.x | Make the two edits in section 6 | ABF-01-P |
| B2 | No public source for 2.6.1 | Use the proposed commit and track the missing security fixes. Watch upstream for new source | Reviewers |
| B3 | The base commit is inside the upstream compromise window | Independent review of 14 commits, or fall back to `1602d556e5` | Reviewers |
| B4 | The source pins CDK 7.28.2, which cannot validate 10 bundled connectors and lacks later security fixes | Approve 7.53.0, then compile the platform against its client and rerun the manifests | Joint ABF-00, then ABF-01-P |
| B5 | Elastic License 2.0 may restrict the planned use | Legal review | Cherragon |
| B6 | Upstream CI does not suit the fork | See below | ABF-01-P |
| B7 | The build relies on Airbyte's `mycloudrepo` for plugins and protocol libraries. Public downloads work, but publishing needs private credentials | Mirror the artifacts, verify checksums and add Gradle dependency verification | ABF-01-P |
| B8 | Floating inputs: base image `3.3`, `postgres:13-alpine`, Datadog agent, registry downloads and automatic runtime updates | Pin by digest or checksum; vendor the registry files | ABF-01-P |

**B6 details.** The public repository has no workflow that publishes images or charts. The workflows it does have:

- `gradle.yml` checks for a chart file at an old path that no longer exists, and uses Airbyte cache and Slack secrets.
- `create-cloud-pr-command.yml` and `create-oss-pr-snapshot-in-cloud.yml` send work to Airbyte's private repository.
- `auto-close-prs.yml` closes pull requests, and the two labelling workflows depend on Airbyte settings.
- `terminate-zombie-build-instances.yml` runs hourly and needs Airbyte's AWS credentials.

Disable or remove these in the fork and add a minimal build workflow with read-only permissions. Also turn off build scans: `settings.gradle.kts` accepts the Develocity terms, so use `--no-scan`.

## 11. Verification performed

The Gradle runs used a private clone inside an `amazoncorretto:21` container on arm64, with plugin version 0.79.0. Edits were made only in that clone. Versions 0.77.0 and 0.80.0 were not tried.

| Result | Check | Command or method |
|---|---|---|
| PASS | Fork, upstream `main` and base SHA match | `git ls-remote https://github.com/airbytehq/airbyte-platform.git refs/heads/main` |
| PASS | `v2.0.0` is an ancestor of the base | `git merge-base --is-ancestor v2.0.0 63d665f6442d2b821fe3ed2a33b209c1b4132da3` |
| PASS | Both 2.6.1 chart packages match the checksums in the chart index | `shasum -a 256 airbyte-2.6.1.tgz airbyte-data-plane-2.6.1.tgz` |
| PASS | Helm lint of both charts, from this source and from 2.6.1 (0 failed) | `docker run --rm -v "$PWD/charts/v2:/c:ro" alpine/helm:3.19.0 lint /c/airbyte /c/airbyte-data-plane` |
| PASS | The test values in section 8 render with the expected images, version and settings | `docker run --rm -v "$PWD:/w:ro" alpine/helm:3.19.0 template abf /w/charts/v2/airbyte -f /w/values-abf.yaml` |
| PASS | 2.6.1 image digests resolved from Docker Hub, except those marked in the JSON file | `docker buildx imagetools inspect airbyte/server:2.6.1` |
| PASS | Migrations and configuration resources in `bootloader:2.6.1` match this source, with the differences in section 2 | Layer download and file comparison |
| PASS | Manifest Server 7.50.1 source match (496 files, arm64) | Layer download and git blob hash comparison |
| FAIL | Unmodified source: `com.dorongold.task-tree` was not found at `build.gradle.kts:32` | `./gradlew --no-scan projects` |
| FAIL | With the root plugin versions added: `org.jetbrains.kotlin.plugin.allopen` was not found in `airbyte-server` | `./gradlew --no-scan projects` |
| FAIL | With all plugin versions added: `server-api/build.gradle.kts:95` does not compile against SnakeYAML 2.x | `./gradlew --no-scan :oss:airbyte-server:compileKotlin` |
| PARTIAL | With both edits from section 6: every module configured and 24 modules compiled their Kotlin code. `generateConfigsDatabaseJooq` and `generateJobsDatabaseJooq` then failed, because the test container had no Docker access. The run was stopped after that, so the bootloader and server were not compiled | `./gradlew --no-scan --continue :oss:airbyte-bootloader:dockerCopyDistribution :oss:airbyte-bootloader:dockerCopyDockerfile :oss:airbyte-server:compileKotlin` |

### Not done

- No unit tests were run, no platform image was built, and nothing was deployed.
- This task compared the Manifest Server contract by reading files. The live results are from ABF-00-C.
- The commits in the compromise window were not fully audited.
- Nothing was published. No existing Airbyte installation was accessed.
- Findings from private Airbyte infrastructure are inferred from public files.
