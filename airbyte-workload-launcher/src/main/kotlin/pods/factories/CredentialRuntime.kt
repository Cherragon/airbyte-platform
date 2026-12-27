/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.workload.launcher.pods.factories

import io.airbyte.workers.pod.FileConstants
import io.airbyte.workload.launcher.constants.EnvVarConstants
import io.fabric8.kubernetes.api.model.Container
import io.fabric8.kubernetes.api.model.ContainerBuilder
import io.fabric8.kubernetes.api.model.EnvVar
import io.fabric8.kubernetes.api.model.ResourceRequirements
import io.fabric8.kubernetes.api.model.SecurityContext
import io.fabric8.kubernetes.api.model.Volume
import io.fabric8.kubernetes.api.model.VolumeBuilder
import io.fabric8.kubernetes.api.model.VolumeMount
import io.fabric8.kubernetes.api.model.VolumeMountBuilder

/**
 * What a job pod needs to run a manifest-only source on the shared image that can renew tokens.
 *
 * The connector's own published image supplies the approved manifest (custom code is refused), so no connector has
 * to be rebuilt. The file that lets the source renew tokens is on a volume that only the source and the
 * init container can see.
 */
object CredentialRuntime {
  const val COPY_CONTAINER_NAME = "connector-code"
  const val CREDENTIALS_VOLUME_NAME = "airbyte-managed-credentials"
  const val CODE_VOLUME_NAME = "airbyte-connector-code"

  private const val CODE_DIR = "/airbyte/integration_code/source_declarative_manifest"
  private const val COPY_DIR = FileConstants.MANAGED_CONNECTOR_CODE_DIR
  private const val RUNTIME_CDK_VERSION = "RUNTIME_CDK_VERSION"
  private val CODE_FILES = listOf("manifest.yaml", "components.py")
  private const val MANIFEST_SHA256 = "MANIFEST_SHA256"

  data class Identity(
    val manifestSha256: String,
    val runtimeVersion: String,
  ) {
    init {
      require(Regex("[0-9a-f]{64}").matches(manifestSha256))
      require(Regex("[0-9]+\\.[0-9]+\\.[0-9]+").matches(runtimeVersion))
    }
  }

  val envVars: List<EnvVar> =
    listOf(
      EnvVar(
        EnvVarConstants.AIRBYTE_MANAGED_CREDENTIALS_FILE,
        "${FileConstants.MANAGED_CREDENTIALS_DIR}/${FileConstants.MANAGED_CREDENTIALS_FILE}",
        null,
      ),
    )

  val volumes: List<Volume> =
    listOf(
      VolumeBuilder()
        .withName(CREDENTIALS_VOLUME_NAME)
        .withNewEmptyDir()
        .withMedium(VolumeFactory.MEMORY_MEDIUM)
        .endEmptyDir()
        .build(),
      VolumeBuilder()
        .withName(CODE_VOLUME_NAME)
        .withNewEmptyDir()
        .endEmptyDir()
        .build(),
    )

  val initMounts: List<VolumeMount> =
    listOf(mount(CREDENTIALS_VOLUME_NAME, FileConstants.MANAGED_CREDENTIALS_DIR), mount(CODE_VOLUME_NAME, COPY_DIR, readOnly = true))

  /** The files are mounted one by one, because a mounted folder would hide the runtime's own files in it. */
  val sourceMounts: List<VolumeMount> =
    listOf(mount(CREDENTIALS_VOLUME_NAME, FileConstants.MANAGED_CREDENTIALS_DIR, readOnly = true)) +
      CODE_FILES.map { mount(CODE_VOLUME_NAME, "$CODE_DIR/$it", readOnly = true, subPath = it) }

  /** Runs in the connector's own image. It fails, and says why, if the connector cannot run on the shared image. */
  fun copyContainer(
    connectorImage: String,
    runtimeImage: String,
    pullPolicy: String?,
    resourceReqs: ResourceRequirements?,
    securityContext: SecurityContext?,
    identity: Identity,
  ): Container {
    require(listOf(connectorImage, runtimeImage).all { Regex("@sha256:[0-9a-f]{64}$").containsMatchIn(it) })
    return ContainerBuilder()
      .withName(COPY_CONTAINER_NAME)
      .withImage(connectorImage)
      .withImagePullPolicy(pullPolicy)
      .withCommand("python", "-c", COPY_SCRIPT)
      .withEnv(
        EnvVar(
          RUNTIME_CDK_VERSION,
          identity.runtimeVersion,
          null,
        ),
        EnvVar(MANIFEST_SHA256, identity.manifestSha256, null),
      ).withVolumeMounts(mount(CODE_VOLUME_NAME, COPY_DIR))
      .withResources(resourceReqs)
      .withSecurityContext(securityContext)
      .withTerminationMessagePolicy("FallbackToLogsOnError")
      .build()
  }

  private fun mount(
    volume: String,
    path: String,
    readOnly: Boolean = false,
    subPath: String? = null,
  ): VolumeMount =
    VolumeMountBuilder()
      .withName(volume)
      .withMountPath(path)
      .withReadOnly(readOnly)
      .withSubPath(subPath)
      .build()

  // An image older than CDK 7 may use parts of the manifest language that were removed since. A newer one than
  // the runtime may use parts that the runtime does not know yet.
  private val COPY_SCRIPT =
    """
    import os, re, shutil, sys, hashlib
    from importlib.metadata import version

    def parse(text):
        return tuple(int(part) for part in re.fullmatch(r"(\d+)\.(\d+)\.(\d+)", text).groups())

    source, target = "$CODE_DIR", "$COPY_DIR"
    manifest = os.path.join(source, "manifest.yaml")
    if not os.path.isfile(manifest) or os.path.getsize(manifest) == 0:
        sys.exit("This connector version has no manifest, so it cannot use a connected account that renews tokens.")
    built_on, runtime = version("airbyte-cdk"), os.environ["$RUNTIME_CDK_VERSION"]
    if not (7, 0, 0) <= parse(built_on) <= parse(runtime):
        sys.exit(
            f"This connector version was built with CDK {built_on}. "
            f"Connected accounts that renew tokens need one from 7.0.0 to {runtime}."
        )
    with open(manifest, "rb") as handle:
        content = handle.read()
    if hashlib.sha256(content).hexdigest() != os.environ["$MANIFEST_SHA256"]:
        sys.exit("Manifest does not match the managed release approval.")
    components = os.path.join(source, "components.py")
    if os.path.isfile(components) and os.path.getsize(components):
        sys.exit("Custom components are not approved for managed token execution.")
    with open(os.path.join(target, "manifest.yaml"), "wb") as handle:
        handle.write(content)
    shutil.copyfile(os.devnull, os.path.join(target, "components.py"))
    """.trimIndent()
}
