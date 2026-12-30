/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.container.orchestrator.worker

import com.fasterxml.jackson.databind.node.JsonNodeFactory
import io.airbyte.config.AirbyteStream
import io.airbyte.config.ConfiguredAirbyteCatalog
import io.airbyte.config.ConfiguredAirbyteStream
import io.airbyte.config.State
import io.airbyte.config.SyncMode
import io.airbyte.container.orchestrator.bookkeeping.StreamStats
import io.airbyte.container.orchestrator.tracker.StreamStatusCompletionTracker
import io.airbyte.container.orchestrator.worker.context.ReplicationContext
import io.airbyte.persistence.job.models.IntegrationLauncherConfig
import io.airbyte.persistence.job.models.ReplicationInput
import io.airbyte.protocol.models.v0.AirbyteStreamNameNamespacePair
import io.airbyte.protocol.models.v0.AirbyteStreamStatusTraceMessage
import io.airbyte.protocol.models.v0.StreamDescriptor
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import java.time.Clock
import java.util.UUID

internal class SyncExecutionCoverageTest {
  private val context =
    ReplicationContextProvider.Context(
      ReplicationContext(
        false,
        UUID.randomUUID(),
        UUID.randomUUID(),
        UUID.randomUUID(),
        8L,
        0,
        UUID.randomUUID(),
        UUID.randomUUID(),
        UUID.randomUUID(),
      ),
      ConfiguredAirbyteCatalog(
        listOf(
          ConfiguredAirbyteStream(
            AirbyteStream("orders", JsonNodeFactory.instance.objectNode(), listOf(SyncMode.FULL_REFRESH), namespace = "public"),
          ),
          ConfiguredAirbyteStream(AirbyteStream("empty", JsonNodeFactory.instance.objectNode(), listOf(SyncMode.FULL_REFRESH))),
        ),
      ),
      false,
      ReplicationInput(),
    )
  private val orders = AirbyteStreamNameNamespacePair("orders", "public")
  private val empty = AirbyteStreamNameNamespacePair("empty", null)
  private val stats = mapOf(orders to Counts(4, 1), empty to Counts(0, 0))

  @Test
  fun `complete executed streams preserve namespace and explicit zero`() {
    val completion = StreamStatusCompletionTracker(Clock.systemUTC())
    completion.startTracking(context.configuredCatalog, false)
    completion.track(completed("orders", "public"))
    completion.track(completed("empty", null))
    val evidence = requireNotNull(buildSyncExecutionCoverage(context, stats, completion::sourceCompleted))
    assertEquals(8L, evidence.jobId)
    assertEquals(context.replicationContext.sourceId, evidence.sourceId)
    assertEquals(context.replicationContext.destinationId, evidence.destinationId)
    assertEquals(listOf(null, "public"), evidence.streams.map { it.namespace })
    assertEquals(listOf(0L, 4L), evidence.streams.map { it.recordsCommitted })
    assertEquals(listOf(0L, 1L), evidence.streams.map { it.recordsRejected })
  }

  @Test
  fun `missing counts missing acknowledgment and synthetic completion each withhold coverage`() {
    assertNull(buildSyncExecutionCoverage(context, stats - empty) { _, _ -> true })
    assertNull(buildSyncExecutionCoverage(context, stats + (empty to Counts(0, 0, false))) { _, _ -> true })
    val completion = StreamStatusCompletionTracker(Clock.systemUTC())
    completion.startTracking(context.configuredCatalog, true)
    completion.track(completed("orders", "public"))
    assertEquals(2, completion.finalize(0, null).size)
    assertNull(buildSyncExecutionCoverage(context, stats, completion::sourceCompleted))
  }

  @Test
  fun `retry saved state and incremental mode each withhold coverage`() {
    assertNull(buildSyncExecutionCoverage(context.copy(replicationContext = context.replicationContext.copy(attempt = 1)), stats) { _, _ -> true })
    val savedState = State().withState(JsonNodeFactory.instance.objectNode().put("cursor", 1))
    assertNull(buildSyncExecutionCoverage(context.copy(replicationInput = ReplicationInput().withState(savedState)), stats) { _, _ -> true })
    val incremental =
      context.configuredCatalog.streams
        .first()
        .copy(syncMode = SyncMode.INCREMENTAL)
    val mixed = ConfiguredAirbyteCatalog(listOf(incremental, context.configuredCatalog.streams.last()))
    assertNull(buildSyncExecutionCoverage(context.copy(configuredCatalog = mixed), stats) { _, _ -> true })
  }

  @Test
  fun `verified managed source revision is carried without the credential selection`() {
    val revision = UUID.randomUUID()
    val launcher =
      IntegrationLauncherConfig().apply {
        setAdditionalProperty(
          "managedCredentialSelection",
          mapOf(
            "sourceId" to context.replicationContext.sourceId.toString(),
            "workspaceId" to context.replicationContext.workspaceId.toString(),
            "configurationRevision" to revision.toString(),
            "references" to mapOf("unused" to "fixture-coordinate"),
          ),
        )
      }
    val managed = context.copy(replicationInput = ReplicationInput().withSourceLauncherConfig(launcher))
    val evidence = requireNotNull(buildSyncExecutionCoverage(managed, stats) { _, _ -> true })
    assertEquals(revision, evidence.sourceConfigurationRevision)
    assertNull(requireNotNull(buildSyncExecutionCoverage(context, stats) { _, _ -> true }).sourceConfigurationRevision)
  }

  private fun completed(
    name: String,
    namespace: String?,
  ) = AirbyteStreamStatusTraceMessage()
    .withStreamDescriptor(StreamDescriptor().withName(name).withNamespace(namespace))
    .withStatus(AirbyteStreamStatusTraceMessage.AirbyteStreamStatus.COMPLETE)

  private data class Counts(
    override val recordsCommitted: Long,
    override val recordsRejected: Long,
    override val hasCompleteDestinationAcknowledgement: Boolean = true,
  ) : StreamStats {
    override val recordsEmitted = recordsCommitted + recordsRejected
    override val recordsFilteredOut = 0L
    override val recordsEstimated = null
    override val bytesCommitted = 0L
    override val bytesEmitted = 0L
    override val bytesFilteredOut = 0L
    override val bytesEstimated = null
    override val additionalStats = emptyMap<String, java.math.BigDecimal>()
  }
}
