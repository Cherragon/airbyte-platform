/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.db.instance.configs.migrations

import io.airbyte.db.factory.FlywayFactory
import io.airbyte.db.instance.configs.AbstractConfigsDatabaseTest
import io.airbyte.db.instance.configs.ConfigsDatabaseMigrator
import io.airbyte.db.instance.development.DevDatabaseMigrator
import org.jooq.exception.DataAccessException
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertDoesNotThrow
import org.junit.jupiter.api.assertThrows
import java.util.UUID

@Suppress("ktlint:standard:class-naming")
internal class V2_1_0_056__CredentialAttemptIdentityAndReceiptTest : AbstractConfigsDatabaseTest() {
  @Test
  fun `keeps open attempts from before and accepts only a whole identity and receipt`() {
    val flyway =
      FlywayFactory.create(
        dataSource,
        javaClass.simpleName,
        ConfigsDatabaseMigrator.DB_IDENTIFIER,
        ConfigsDatabaseMigrator.MIGRATION_FILE_LOCATION,
      )
    val migrator = ConfigsDatabaseMigrator(database!!, flyway)
    DevDatabaseMigrator(migrator, V2_1_0_055__SourceConfigurationRevision().version).createBaseline()
    val ctx = dslContext!!
    val attempt = UUID.randomUUID()
    ctx.execute(
      """
      INSERT INTO credential_attempt
        (id, workload_id, workspace_id, account_tenant_id, account_workspace_id, binding_id, profile_id, operation, status, expires_at)
      SELECT ?, 'workload', id, id, id, id, 'profile', 'read', 'open', NOW() + INTERVAL '1 hour' FROM (SELECT gen_random_uuid() AS id) ids
      """.trimIndent(),
      attempt,
    )
    migrator.migrate()

    val row = ctx.fetchOne("SELECT status, operation_id, authentication_digest, receipt_status FROM credential_attempt WHERE id = ?", attempt)!!
    assertEquals(listOf("open", null, null, null), row.intoList())

    fun update(changes: String) = ctx.execute("UPDATE credential_attempt SET $changes WHERE id = ?", attempt)
    val identity =
      "operation_id = id, resource_id = id, installation_id = id, deployment_epoch = id, authority_version = 'v', authentication_digest"
    assertThrows<DataAccessException> { update("operation_id = id") }
    assertThrows<DataAccessException> { update("$identity = 'secret'") }
    assertDoesNotThrow { update("$identity = '${"a".repeat(64)}'") }
    assertThrows<DataAccessException> { update("receipt_status = 'admitted'") }
    assertThrows<DataAccessException> { update("receipt_status = 'open', receipt_generation = 1") }
    assertDoesNotThrow { update("receipt_status = 'admitted', receipt_generation = 1") }
  }
}
