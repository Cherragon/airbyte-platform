/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.workers.commands

import com.fasterxml.jackson.databind.JsonNode
import io.airbyte.commons.json.Jsons
import io.airbyte.commons.temporal.scheduling.CheckCommandInput
import io.airbyte.commons.temporal.scheduling.DiscoverCommandInput
import io.airbyte.config.ActorContext
import io.airbyte.config.ActorType
import io.airbyte.config.StandardCheckConnectionInput
import io.airbyte.config.StandardDiscoverCatalogInput
import io.airbyte.config.WorkloadPriority
import io.airbyte.micronaut.runtime.AirbyteWorkerConfig
import io.airbyte.persistence.job.models.IntegrationLauncherConfig
import io.airbyte.persistence.job.models.JobRunConfig
import io.airbyte.workers.temporal.workflows.ConnectorCommandActivityImpl.Companion.toWorkerModels
import io.airbyte.workers.workload.WorkloadIdGenerator
import io.mockk.mockk
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.nio.file.Path
import java.util.UUID

/** Contexts compares the selection in the stored workload, where an original image has nulls for the runtime. */
class ManagedSelectionCommandTest {
  private val config = Jsons.jsonNode(mapOf("password" to mapOf("_secret" to "account:id/postgres.login#password")))
  private val jobRunConfig = JobRunConfig().withJobId("1").withAttemptId(0)
  private val launcherConfig =
    IntegrationLauncherConfig().withDockerImage(IMAGE).withPriority(WorkloadPriority.HIGH).also {
      it.setAdditionalProperty("managedCredentialSelection", SELECTION)
    }
  private val actor =
    ActorContext()
      .withActorId(UUID.randomUUID())
      .withActorDefinitionId(UUID.randomUUID())
      .withWorkspaceId(UUID.randomUUID())
      .withOrganizationId(UUID.randomUUID())

  @Test
  fun `a check stores the selection with its nulls`() {
    val input =
      StandardCheckConnectionInput().withActorType(ActorType.SOURCE).withConnectionConfiguration(config).withActorContext(actor)
    // The input travels through Temporal as JSON.
    val received = Jsons.serialize(CheckCommandInput.CheckConnectionInput(jobRunConfig, launcherConfig, input))
    val command =
      CheckCommand(Path.of("/tmp"), mockk(), mockk(), WorkloadIdGenerator(), mockk(relaxed = true), mockk(), mockk(relaxed = true))

    val stored =
      command.buildWorkloadCreateRequest(
        Jsons.deserialize(received, CheckCommandInput.CheckConnectionInput::class.java).toWorkerModels(),
        null,
      )

    assertStored(Jsons.deserialize(stored.workloadInput), "checkConnectionInput")
  }

  @Test
  fun `a discover stores the selection with its nulls`() {
    val input = StandardDiscoverCatalogInput().withConnectionConfiguration(config).withActorContext(actor).withManual(true)
    val received = Jsons.serialize(DiscoverCommandInput.DiscoverCatalogInput(jobRunConfig, launcherConfig, input))
    val command =
      DiscoverCommand(
        Path.of("/tmp"),
        mockk(),
        mockk(),
        AirbyteWorkerConfig(),
        WorkloadIdGenerator(),
        mockk(relaxed = true),
        mockk(relaxed = true),
      )

    val stored =
      command.buildWorkloadCreateRequest(
        Jsons.deserialize(received, DiscoverCommandInput.DiscoverCatalogInput::class.java).toWorkerModels(),
        null,
      )

    assertStored(Jsons.deserialize(stored.workloadInput), "discoverCatalogInput")
  }

  private fun assertStored(
    workload: JsonNode,
    input: String,
  ) {
    val launcher = workload.path("launcherConfig")
    assertEquals(IMAGE, launcher.path("dockerImage").textValue())
    assertEquals(SELECTION, launcher.path("managedCredentialSelection"))
    for (key in RUNTIME_KEYS) {
      assertTrue(launcher.path("managedCredentialSelection").get(key).isNull, key)
    }
    assertEquals(config, workload.path(input).path("connectionConfiguration"))
  }

  companion object {
    private const val IMAGE = "docker.io/airbyte/source-postgres:3.8.11@sha256:aaaa"
    private val RUNTIME_KEYS = listOf("runtimeImage", "runtimeReleaseId", "runtimeVersion", "manifestSha256", "authenticators")
    private val SELECTION = Jsons.jsonNode(mapOf("version" to 3, "pinnedSourceImage" to IMAGE) + RUNTIME_KEYS.associateWith { null })
  }
}
