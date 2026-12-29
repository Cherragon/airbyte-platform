/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.persistence.job

import io.airbyte.api.client.WebUrlHelper
import io.airbyte.config.DestinationConnection
import io.airbyte.config.SourceConnection
import io.airbyte.config.StandardSync
import io.airbyte.data.ConfigNotFoundException
import io.airbyte.data.services.WorkspaceService
import io.airbyte.notification.messages.ConnectionInfo
import io.airbyte.notification.messages.DestinationInfo
import io.airbyte.notification.messages.SourceInfo
import io.airbyte.notification.messages.WorkspaceInfo
import java.util.UUID

internal const val JOB_NOTIFICATION_SNAPSHOT = "terminalSyncNotificationSnapshot"

data class JobNotificationSnapshot(
  val organizationId: UUID,
  val workspace: WorkspaceInfo,
  val connection: ConnectionInfo,
  val source: SourceInfo,
  val destination: DestinationInfo,
  val connectionCreatedAt: Long?,
)

class JobNotificationSnapshotProvider(
  private val target: JobNotificationTarget,
  private val workspaces: WorkspaceService,
  private val urls: WebUrlHelper,
) {
  fun capture(
    workspaceId: UUID,
    connection: StandardSync,
    source: SourceConnection,
    destination: DestinationConnection,
  ): JobNotificationSnapshot? {
    if (!target.enabled || target.workspaceId != workspaceId || connection.status == StandardSync.Status.DEPRECATED) return null
    if (source.workspaceId != workspaceId || destination.workspaceId != workspaceId ||
      connection.sourceId != source.sourceId || connection.destinationId != destination.destinationId
    ) {
      return null
    }
    val workspace =
      try {
        workspaces.getStandardWorkspaceNoSecrets(workspaceId, false)
      } catch (_: ConfigNotFoundException) {
        return null
      }
    val organizationId = workspace.organizationId ?: return null
    val connectionId = connection.connectionId ?: return null
    val connectionName = connection.name ?: return null
    val sourceName = source.name ?: return null
    val destinationName = destination.name ?: return null
    val workspaceName = workspace.name ?: return null
    return JobNotificationSnapshot(
      organizationId,
      WorkspaceInfo(workspaceId, workspaceName, urls.getWorkspaceUrl(workspaceId)),
      ConnectionInfo(connectionId, connectionName, urls.getConnectionUrl(workspaceId, connectionId)),
      SourceInfo(source.sourceId, sourceName, urls.getSourceUrl(workspaceId, source.sourceId)),
      DestinationInfo(destination.destinationId, destinationName, urls.getDestinationUrl(workspaceId, destination.destinationId)),
      connection.createdAt,
    )
  }
}
