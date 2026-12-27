/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.workload.launcher.pods.factories

import io.airbyte.featureflag.ANONYMOUS
import io.airbyte.featureflag.Connection
import io.airbyte.featureflag.FeatureFlagClient
import io.airbyte.featureflag.UseCustomK8sScheduler
import io.airbyte.micronaut.runtime.AirbyteWorkerConfig
import io.airbyte.workload.launcher.ArchitectureDecider
import io.airbyte.workload.launcher.constants.EnvVarConstants
import io.airbyte.workload.launcher.context.WorkloadSecurityContextProvider
import io.airbyte.workload.launcher.pipeline.stages.model.ArchitectureEnvironmentVariables
import io.fabric8.kubernetes.api.model.EnvVar
import io.fabric8.kubernetes.api.model.LocalObjectReference
import io.fabric8.kubernetes.api.model.Pod
import io.fabric8.kubernetes.api.model.PodBuilder
import io.fabric8.kubernetes.api.model.ResourceRequirements
import jakarta.inject.Named
import jakarta.inject.Singleton
import java.util.UUID

@Singleton
data class ReplicationPodFactory(
  private val featureFlagClient: FeatureFlagClient,
  private val initContainerFactory: InitContainerFactory,
  private val replContainerFactory: ReplicationContainerFactory,
  private val profilerContainerFactory: ProfilerContainerFactory,
  private val volumeFactory: VolumeFactory,
  private val workloadSecurityContextProvider: WorkloadSecurityContextProvider,
  private val nodeSelectionFactory: NodeSelectionFactory,
  @Named("replicationImagePullSecrets") private val imagePullSecrets: List<LocalObjectReference>,
  private val airbyteWorkerConfig: AirbyteWorkerConfig,
) {
  internal fun create(
    podName: String,
    allLabels: Map<String, String>,
    annotations: Map<String, String>,
    nodeSelectors: Map<String, String>,
    // TODO: Consider moving container creation to the caller to avoid prop drilling.
    orchImage: String,
    sourceImage: String,
    destImage: String,
    orchResourceReqs: ResourceRequirements?,
    sourceResourceReqs: ResourceRequirements?,
    destResourceReqs: ResourceRequirements?,
    orchRuntimeEnvVars: List<EnvVar>,
    sourceRuntimeEnvVars: List<EnvVar>,
    destRuntimeEnvVars: List<EnvVar>,
    isFileTransfer: Boolean,
    workspaceId: UUID,
    enableAsyncProfiler: Boolean = false,
    profilingMode: String = "cpu",
    architectureEnvironmentVariables: ArchitectureEnvironmentVariables = ArchitectureDecider.buildLegacyEnvironment(),
    sourceCredentialRuntimeImage: String? = null,
    runtimeIdentity: CredentialRuntime.Identity? = null,
  ): Pod {
    // TODO: We should inject the scheduler from the ENV and use this just for overrides
    val schedulerName = featureFlagClient.stringVariation(UseCustomK8sScheduler, Connection(ANONYMOUS))

    val usesCredentialRuntime = sourceCredentialRuntimeImage != null
    val replicationVolumes = volumeFactory.replication(isFileTransfer, enableAsyncProfiler, architectureEnvironmentVariables)
    val copyCode =
      sourceCredentialRuntimeImage?.let {
        CredentialRuntime.copyContainer(
          connectorImage = sourceImage,
          runtimeImage = it,
          identity = requireNotNull(runtimeIdentity) { "Missing managed executable identity." },
          pullPolicy = airbyteWorkerConfig.job.kubernetes.main.container.imagePullPolicy,
          resourceReqs = orchResourceReqs,
          securityContext = workloadSecurityContextProvider.rootlessContainerSecurityContext(),
        )
      }
    val initContainer =
      initContainerFactory.create(
        resourceReqs = orchResourceReqs,
        volumeMounts = replicationVolumes.orchVolumeMounts + if (usesCredentialRuntime) CredentialRuntime.initMounts else emptyList(),
        runtimeEnvVars = orchRuntimeEnvVars + architectureEnvironmentVariables.platformEnvironmentVariables,
        workspaceId = workspaceId,
      )

    val orchContainer =
      replContainerFactory.createOrchestrator(
        resourceReqs = orchResourceReqs,
        volumeMounts = replicationVolumes.orchVolumeMounts,
        runtimeEnvVars = orchRuntimeEnvVars + architectureEnvironmentVariables.platformEnvironmentVariables,
        image = orchImage,
      )

    val sourceContainer =
      replContainerFactory.createSource(
        resourceReqs = sourceResourceReqs,
        volumeMounts = replicationVolumes.sourceVolumeMounts + if (usesCredentialRuntime) CredentialRuntime.sourceMounts else emptyList(),
        runtimeEnvVars =
          sourceRuntimeEnvVars +
            architectureEnvironmentVariables.sourceEnvironmentVariables.filterNot {
              it.name in EnvVarConstants.SYNC_IDENTITY_NAMES || it.name.startsWith(EnvVarConstants.FUSION_COPY_PREFIX) ||
                it.name == EnvVarConstants.FUSION_COPY_ENDPOINT || it.name == EnvVarConstants.AWS_ENDPOINT_URL
            },
        image = sourceCredentialRuntimeImage ?: sourceImage,
      )

    val destContainer =
      replContainerFactory.createDestination(
        resourceReqs = destResourceReqs,
        volumeMounts = replicationVolumes.destVolumeMounts,
        runtimeEnvVars =
          destRuntimeEnvVars +
            architectureEnvironmentVariables.destinationEnvironmentVariables.filterNot {
              it.name in EnvVarConstants.SYNC_IDENTITY_NAMES || it.name.startsWith(EnvVarConstants.FUSION_COPY_PREFIX) ||
                it.name == EnvVarConstants.FUSION_COPY_ENDPOINT || it.name == EnvVarConstants.AWS_ENDPOINT_URL
            },
        image = destImage,
      )

    val nodeSelection = nodeSelectionFactory.createNodeSelection(nodeSelectors, allLabels)

    val containers = mutableListOf(orchContainer, sourceContainer, destContainer)

    if (enableAsyncProfiler) {
      containers.add(profilerContainerFactory.create(orchRuntimeEnvVars, replicationVolumes.profilerVolumeMounts, profilingMode))
    }

    return PodBuilder()
      .withApiVersion("v1")
      .withNewMetadata()
      .withName(podName)
      .withLabels<Any, Any>(allLabels)
      .withAnnotations<Any, Any>(annotations)
      .endMetadata()
      .withNewSpec()
      .withSchedulerName(schedulerName)
      .withServiceAccount(airbyteWorkerConfig.job.kubernetes.serviceAccount)
      .withRestartPolicy("Never")
      .withInitContainers(listOfNotNull(copyCode, initContainer))
      .withShareProcessNamespace(enableAsyncProfiler)
      .withContainers(containers)
      .withImagePullSecrets(imagePullSecrets)
      .withVolumes(replicationVolumes.allVolumes + if (usesCredentialRuntime) CredentialRuntime.volumes else emptyList())
      .withNodeSelector<Any, Any>(nodeSelection.nodeSelectors)
      .withTolerations(nodeSelection.tolerations)
      .withAffinity(nodeSelection.podAffinity)
      .withAutomountServiceAccountToken(false)
      .withSecurityContext(
        when {
          enableAsyncProfiler -> workloadSecurityContextProvider.rootSecurityContext()
          architectureEnvironmentVariables.isSocketBased() ->
            workloadSecurityContextProvider.socketRootlessPodSecurityContext()
          else ->
            workloadSecurityContextProvider.defaultPodSecurityContext()
        },
      ).endSpec()
      .build()
  }

  internal fun createReset(
    podName: String,
    allLabels: Map<String, String>,
    annotations: Map<String, String>,
    nodeSelectors: Map<String, String>,
    // TODO: Consider moving container creation to the caller to avoid prop drilling.
    orchImage: String,
    destImage: String,
    orchResourceReqs: ResourceRequirements?,
    destResourceReqs: ResourceRequirements?,
    orchRuntimeEnvVars: List<EnvVar>,
    destRuntimeEnvVars: List<EnvVar>,
    isFileTransfer: Boolean,
    workspaceId: UUID,
    architectureEnvironmentVariables: ArchitectureEnvironmentVariables = ArchitectureDecider.buildLegacyEnvironment(),
  ): Pod {
    // TODO: We should inject the scheduler from the ENV and use this just for overrides
    val schedulerName = featureFlagClient.stringVariation(UseCustomK8sScheduler, Connection(ANONYMOUS))

    val replicationVolumes = volumeFactory.replication(useStaging = isFileTransfer, architecture = architectureEnvironmentVariables)
    val initContainer =
      initContainerFactory.create(
        resourceReqs = orchResourceReqs,
        volumeMounts = replicationVolumes.orchVolumeMounts,
        runtimeEnvVars = orchRuntimeEnvVars + architectureEnvironmentVariables.platformEnvironmentVariables,
        workspaceId = workspaceId,
      )

    val orchContainer =
      replContainerFactory.createOrchestrator(
        resourceReqs = orchResourceReqs,
        volumeMounts = replicationVolumes.orchVolumeMounts,
        runtimeEnvVars = orchRuntimeEnvVars + architectureEnvironmentVariables.platformEnvironmentVariables,
        image = orchImage,
      )

    val destContainer =
      replContainerFactory.createDestination(
        resourceReqs = destResourceReqs,
        volumeMounts = replicationVolumes.destVolumeMounts,
        runtimeEnvVars =
          destRuntimeEnvVars +
            architectureEnvironmentVariables.destinationEnvironmentVariables.filterNot {
              it.name in EnvVarConstants.SYNC_IDENTITY_NAMES || it.name.startsWith(EnvVarConstants.FUSION_COPY_PREFIX) ||
                it.name == EnvVarConstants.FUSION_COPY_ENDPOINT || it.name == EnvVarConstants.AWS_ENDPOINT_URL
            },
        image = destImage,
      )

    val nodeSelection = nodeSelectionFactory.createResetNodeSelection(nodeSelectors)

    return PodBuilder()
      .withApiVersion("v1")
      .withNewMetadata()
      .withName(podName)
      .withLabels<Any, Any>(allLabels)
      .withAnnotations<Any, Any>(annotations)
      .endMetadata()
      .withNewSpec()
      .withSchedulerName(schedulerName)
      .withServiceAccount(airbyteWorkerConfig.job.kubernetes.serviceAccount)
      .withRestartPolicy("Never")
      .withInitContainers(initContainer)
      .withContainers(orchContainer, destContainer)
      .withImagePullSecrets(imagePullSecrets)
      .withVolumes(replicationVolumes.allVolumes)
      .withNodeSelector<Any, Any>(nodeSelection.nodeSelectors)
      .withTolerations(nodeSelection.tolerations)
      .withAffinity(nodeSelection.podAffinity)
      .withAutomountServiceAccountToken(false)
      .withSecurityContext(workloadSecurityContextProvider.defaultPodSecurityContext())
      .endSpec()
      .build()
  }
}
