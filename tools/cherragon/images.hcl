# The ten platform images Cherragon publishes, for `docker buildx bake`.
#
# Each image copies a Gradle build output onto a base image, and nothing runs during the
# build. So one machine builds both CPU types without emulating one of them.

variable "REGISTRY" {
  default = "ghcr.io/cherragon"
}

variable "TAG" {
  default = "dev"
}

variable "REVISION" {
  default = ""
}

group "default" {
  targets = ["app", "db"]
}

target "_common" {
  platforms = ["linux/amd64", "linux/arm64"]
  args = {
    VERSION = TAG
  }
  labels = {
    "org.opencontainers.image.source"   = "https://github.com/Cherragon/airbyte-platform"
    "org.opencontainers.image.revision" = REVISION
    "org.opencontainers.image.version"  = TAG
    "org.opencontainers.image.licenses" = "Elastic-2.0"
  }
  # The Dockerfiles name floating tags. To update one, change its digest here.
  contexts = {
    "airbyte/airbyte-base-java-image:3.3" = "docker-image://airbyte/airbyte-base-java-image:3.3.19@sha256:0737e78fa6038669f64eb1ba67971ee9f3f22f0b201a3f186a4ce770beafca99"
    "postgres:13-alpine"                  = "docker-image://postgres:13-alpine@sha256:fb9065b6e3e213bdc07edd372a5b2a26245840b7fb65d1fd8b6700106d51805c"
  }
}

target "app" {
  inherits = ["_common"]
  name     = item.image
  matrix = {
    item = [
      { image = "server", module = "airbyte-server" },
      { image = "worker", module = "airbyte-workers" },
      { image = "cron", module = "airbyte-cron" },
      { image = "bootloader", module = "airbyte-bootloader" },
      { image = "workload-launcher", module = "airbyte-workload-launcher" },
      { image = "workload-api-server", module = "airbyte-workload-api-server" },
      { image = "container-orchestrator", module = "airbyte-container-orchestrator" },
      { image = "connector-sidecar", module = "airbyte-connector-sidecar" },
      { image = "workload-init-container", module = "airbyte-workload-init-container" },
    ]
  }
  context    = "${item.module}/build/airbyte/docker"
  dockerfile = "../../../Dockerfile"
  tags       = ["${REGISTRY}/airbyte-${item.image}:${TAG}"]
}

target "db" {
  inherits   = ["_common"]
  context    = "airbyte-db/db-lib/build/airbyte/docker"
  dockerfile = "../../../Dockerfile"
  tags       = ["${REGISTRY}/airbyte-db:${TAG}"]
}
