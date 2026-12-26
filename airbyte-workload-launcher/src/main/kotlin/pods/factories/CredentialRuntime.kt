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
 * The connector's own published image supplies the manifest and any custom code, so no connector has
 * to be rebuilt. The file that lets the source renew tokens is on a volume that only the source and the
 * init container can see.
 */
object CredentialRuntime {
  const val COPY_CONTAINER_NAME = "connector-code"
  const val CREDENTIALS_VOLUME_NAME = "airbyte-managed-credentials"
  const val CODE_VOLUME_NAME = "airbyte-connector-code"

  private const val CODE_DIR = "/airbyte/integration_code/source_declarative_manifest"
  private const val COPY_DIR = "/connector-code"
  private const val RUNTIME_CDK_VERSION = "RUNTIME_CDK_VERSION"
  private val CODE_FILES = listOf("manifest.yaml", "components.py")
  private val CDK_VERSION_IN_TAG = Regex(""":(\d+\.\d+\.\d+)[^:/@]*@""")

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

  val initMounts: List<VolumeMount> = listOf(mount(CREDENTIALS_VOLUME_NAME, FileConstants.MANAGED_CREDENTIALS_DIR))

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
  ): Container =
    ContainerBuilder()
      .withName(COPY_CONTAINER_NAME)
      .withImage(connectorImage)
      .withImagePullPolicy(pullPolicy)
      .withCommand("python", "-c", COPY_SCRIPT)
      .withEnv(
        EnvVar(
          RUNTIME_CDK_VERSION,
          CDK_VERSION_IN_TAG
            .find(runtimeImage)
            ?.groupValues
            ?.get(1)
            .orEmpty(),
          null,
        ),
      ).withVolumeMounts(mount(CODE_VOLUME_NAME, COPY_DIR))
      .withResources(resourceReqs)
      .withSecurityContext(securityContext)
      .withTerminationMessagePolicy("FallbackToLogsOnError")
      .build()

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
    import os, re, shutil, sys
    from importlib.metadata import version

    def parse(text):
        return tuple(int(part) for part in re.match(r"(\d+)\.(\d+)\.(\d+)", text).groups())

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
    shutil.copyfile(manifest, os.path.join(target, "manifest.yaml"))
    components = os.path.join(source, "components.py")
    # Always written, because the source's container mounts it by name.
    shutil.copyfile(components if os.path.isfile(components) else os.devnull, os.path.join(target, "components.py"))
    """.trimIndent()
}
