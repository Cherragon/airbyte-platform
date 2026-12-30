/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.container.orchestrator.worker

import io.airbyte.commons.json.Jsons
import io.airbyte.config.SyncExecutionCoverage
import io.airbyte.container.orchestrator.bookkeeping.StreamStats
import io.airbyte.protocol.models.v0.AirbyteStreamNameNamespacePair
import java.util.UUID

/** Attest a complete fresh snapshot only when each input stream has its own completion and counts. */
internal fun buildSyncExecutionCoverage(
  context: ReplicationContextProvider.Context,
  stats: Map<AirbyteStreamNameNamespacePair, StreamStats>,
  sourceCompleted: (String, String?) -> Boolean,
): SyncExecutionCoverage? {
  val replication = context.replicationContext
  val state = context.replicationInput.state?.state
  if (replication.isReset || replication.attempt != 0 ||
    (state != null && !state.isNull && !(state.isContainerNode && state.isEmpty))
  ) {
    return null
  }

  val selected = context.configuredCatalog.streams
  if (selected.isEmpty()) return null
  val countsByStream = stats.entries.associate { (key, counts) -> (key.namespace?.ifEmpty { null } to key.name) to counts }
  val selectedKeys = selected.map { it.stream.namespace?.ifEmpty { null } to it.stream.name }.toSet()
  if (selectedKeys.size != selected.size || countsByStream.size != stats.size || countsByStream.keys != selectedKeys) return null

  val streams =
    selected
      .map { stream ->
        val name = stream.stream.name
        val namespace = stream.stream.namespace?.ifEmpty { null }
        if (name.isBlank() || stream.syncMode.value() != "full_refresh" ||
          stream.mappers.isNotEmpty() || stream.includeFiles || !sourceCompleted(name, namespace)
        ) {
          return null
        }
        val counts = countsByStream.getValue(namespace to name)
        val committed = counts.recordsCommitted
        val rejected = counts.recordsRejected
        if (committed < 0 || rejected < 0 || !counts.hasCompleteDestinationAcknowledgement || counts.recordsFilteredOut != 0L ||
          counts.recordsEmitted < rejected || counts.recordsEmitted - rejected != committed
        ) {
          return null
        }
        SyncExecutionCoverage.Stream(namespace, name, stream.syncMode.value(), stream.destinationSyncMode.value(), committed, rejected)
      }.sortedWith(compareBy({ it.namespace }, { it.name }))
  val sourceRevision =
    context.replicationInput.sourceLauncherConfig?.additionalProperties?.get("managedCredentialSelection")?.let { selection ->
      runCatching {
        val data = Jsons.jsonNode(selection)
        require(data.path("sourceId").textValue() == replication.sourceId.toString())
        require(data.path("workspaceId").textValue() == replication.workspaceId.toString())
        UUID.fromString(data.path("configurationRevision").textValue())
      }.getOrNull()
    }
  return SyncExecutionCoverage(
    SyncExecutionCoverage.VERSION,
    replication.jobId,
    replication.connectionId,
    replication.sourceId,
    replication.destinationId,
    replication.attempt,
    streams,
    sourceRevision,
  )
}
