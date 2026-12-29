/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.db.instance.jobs.migrations

import io.airbyte.db.factory.FlywayFactory
import io.airbyte.db.instance.jobs.AbstractJobsDatabaseTest
import io.airbyte.db.instance.jobs.JobsDatabaseMigrator
import org.jooq.DSLContext
import org.jooq.exception.DataAccessException
import org.jooq.impl.DSL
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.UUID

@Suppress("ktlint:standard:class-naming")
class V2_1_0_004__AddJobNotificationDeliveryTest : AbstractJobsDatabaseTest() {
  @Test
  fun `delivery intent enforces identity and lifecycle constraints`() {
    val flyway =
      FlywayFactory.create(
        dataSource!!,
        javaClass.simpleName,
        JobsDatabaseMigrator.DB_IDENTIFIER,
        JobsDatabaseMigrator.MIGRATION_FILE_LOCATION,
      )
    JobsDatabaseMigrator(database!!, flyway).migrate()
    val ctx = dslContext!!
    val workspace = UUID.randomUUID()
    val connection = UUID.randomUUID()
    val organization = UUID.randomUUID()
    val target = UUID.randomUUID()
    val job = insertJob(ctx, connection)
    val otherJob = insertJob(ctx, connection)
    val insert =
      """
      INSERT INTO job_notification_delivery (
        job_id, target_id, target_fingerprint, event_id, organization_id, workspace_id,
        connection_id, job_status, payload, state, next_transport, next_attempt_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, 'succeeded', '{}', 'pending', 'webhook', now())
      """.trimIndent()
    val event = "$workspace:$connection:$job"

    assertEquals(1, ctx.execute(insert, job, target, "fixture-target", event, organization, workspace, connection))
    assertEquals(
      "23505",
      assertThrows<DataAccessException> {
        ctx.execute(insert, job, target, "fixture-target", "different-event", organization, workspace, connection)
      }.sqlState(),
    )
    assertEquals(
      "23505",
      assertThrows<DataAccessException> {
        ctx.execute(insert, otherJob, target, "fixture-target", event, organization, workspace, connection)
      }.sqlState(),
    )
    assertEquals(
      "23503",
      assertThrows<DataAccessException> {
        ctx.execute("DELETE FROM jobs WHERE id = ?", job)
      }.sqlState(),
    )

    val update = "UPDATE job_notification_delivery SET "
    assertEquals("23514", assertThrows<DataAccessException> { ctx.execute(update + "job_status = 'running'") }.sqlState())
    assertEquals("23514", assertThrows<DataAccessException> { ctx.execute(update + "payload = NULL") }.sqlState())
    assertEquals("23514", assertThrows<DataAccessException> { ctx.execute(update + "state = 'delivering'") }.sqlState())
    assertEquals("23514", assertThrows<DataAccessException> { ctx.execute(update + "state = 'delivered'") }.sqlState())
    assertEquals(1, ctx.execute(update + "state = 'delivering', lease_token = ?, lease_until = now()", UUID.randomUUID()))
    assertEquals(
      1,
      ctx.execute(
        update + "state = 'delivered', lease_token = NULL, lease_until = NULL, delivered_via = 'webhook', delivered_at = now()",
      ),
    )
    assertEquals("delivered", ctx.fetchValue("SELECT state FROM job_notification_delivery"))
    assertEquals(1, ctx.execute("DELETE FROM job_notification_delivery WHERE job_id = ?", job))
    assertEquals(1, ctx.execute("DELETE FROM jobs WHERE id = ?", job))
    assertEquals(0, ctx.fetchCount(DSL.table("job_notification_delivery")))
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
