/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.persistence.job

import io.airbyte.db.factory.DSLContextFactory
import io.airbyte.db.factory.DataSourceFactory
import io.airbyte.db.instance.DatabaseConstants
import io.airbyte.db.instance.test.TestDatabaseProviders
import io.airbyte.domain.models.auth.WorkspaceAndOrganization
import io.airbyte.test.utils.Databases
import org.jooq.DSLContext
import org.jooq.SQLDialect
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.testcontainers.containers.PostgreSQLContainer
import java.time.Instant
import java.time.OffsetDateTime
import java.util.UUID

internal class JobNotificationStatusReaderTest {
  @Test
  fun `reads only the exact tracked job in the configured target and saved scope`() {
    PostgreSQLContainer<Nothing>(DatabaseConstants.DEFAULT_DATABASE_VERSION).use { postgres ->
      postgres.start()
      val dataSource = Databases.createDataSource(postgres)
      try {
        val ctx = DSLContextFactory.create(dataSource, SQLDialect.POSTGRES)
        val jobs = TestDatabaseProviders(dataSource, ctx).createNewJobsDatabase()
        val workspace = UUID.randomUUID()
        val organization = UUID.randomUUID()
        val connection = UUID.randomUUID()
        val target =
          JobNotificationTarget().apply {
            enabled = true
            workspaceId = workspace
            targetId = UUID.randomUUID()
          }
        val owner = WorkspaceAndOrganization(workspace, organization)
        val reader = JobNotificationStatusReader(jobs, target)
        val job = insertJob(ctx, connection)
        val oldJob = insertJob(ctx, connection)
        val invalidSnapshotJob = insertJob(ctx, connection)
        val event = "$workspace:$connection:$job"
        val created = OffsetDateTime.parse("2026-01-01T00:00:00Z")
        val attempted = created.plusSeconds(1)
        val acknowledged = attempted.plusSeconds(2)

        ctx.execute(
          """
          INSERT INTO job_notification_delivery (
            job_id, target_id, target_fingerprint, event_id, organization_id, workspace_id,
            connection_id, job_status, payload, state, next_transport, attempt_count, created_at,
            last_attempt_at, delivered_at, delivered_via, webhook_status, webhook_attempts,
            webhook_last_attempt_at, kafka_status, kafka_attempts, kafka_last_attempt_at
          ) VALUES (?, ?, 'fingerprint', ?, ?, ?, ?, 'succeeded', 'fixture-payload',
            'delivered', 'kafka', 1, ?::timestamptz, ?::timestamptz, ?::timestamptz, 'kafka',
            'failed', 1, ?::timestamptz, 'acknowledged', 1, ?::timestamptz)
          """.trimIndent(),
          job,
          target.targetId,
          event,
          organization,
          workspace,
          connection,
          created,
          attempted,
          acknowledged,
          attempted,
          attempted,
        )
        ctx.execute(
          """
          INSERT INTO job_notification_delivery (
            job_id, target_id, target_fingerprint, event_id, workspace_id,
            connection_id, job_status, state, next_transport, last_error_code
          ) VALUES (?, ?, 'fingerprint', ?, ?, ?, 'succeeded', 'exhausted', 'webhook', 'invalid_snapshot')
          """.trimIndent(),
          invalidSnapshotJob,
          target.targetId,
          "$workspace:$connection:$invalidSnapshotJob",
          workspace,
          connection,
        )

        val status = requireNotNull(reader.read(job, connection, owner))
        assertEquals(
          JobNotificationStatus(
            state = "delivered",
            eventId = event,
            deliveredVia = "kafka",
            createdAt = Instant.parse("2026-01-01T00:00:00Z"),
            lastAttemptAt = attempted.toInstant(),
            deliveredAt = acknowledged.toInstant(),
            nextAttemptAt = null,
            lastErrorCode = null,
            attemptCount = 1,
            webhook = JobNotificationStatus.Transport("failed", 1, attempted.toInstant()),
            kafka = JobNotificationStatus.Transport("acknowledged", 1, attempted.toInstant()),
          ),
          status,
        )
        assertEquals("invalid_snapshot", reader.read(invalidSnapshotJob, connection, owner)?.lastErrorCode)
        assertNull(reader.read(oldJob, connection, owner))
        assertNull(reader.read(job, UUID.randomUUID(), owner))
        assertNull(reader.read(job, connection, owner.copy(workspaceId = UUID.randomUUID())))
        assertNull(reader.read(job, connection, owner.copy(organizationId = UUID.randomUUID())))
        assertNotNull(reader.read(job, connection, owner))
        target.targetId = UUID.randomUUID()
        assertNull(reader.read(job, connection, owner))
        target.enabled = false
        target.targetId = null
        assertNull(reader.read(job, connection, owner))
      } finally {
        DataSourceFactory.close(dataSource)
      }
    }
  }

  private fun insertJob(
    ctx: DSLContext,
    connection: UUID,
  ): Long =
    ctx.fetchValue(
      """
      INSERT INTO jobs (config_type, scope, status, config, created_at, updated_at)
      VALUES ('sync', ?, 'succeeded', '{}'::jsonb, now(), now())
      RETURNING id
      """.trimIndent(),
      connection.toString(),
    ) as Long
}
