/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.db.instance.configs.migrations

import io.airbyte.db.factory.FlywayFactory
import io.airbyte.db.instance.DatabaseConstants.ACCOUNT_WORKSPACE_MAPPING_TABLE
import io.airbyte.db.instance.DatabaseConstants.CREDENTIAL_ATTEMPT_TABLE
import io.airbyte.db.instance.configs.AbstractConfigsDatabaseTest
import io.airbyte.db.instance.configs.ConfigsDatabaseMigrator
import io.airbyte.db.instance.development.DevDatabaseMigrator
import org.jooq.DSLContext
import org.jooq.exception.IntegrityConstraintViolationException
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.UUID

@Suppress("ktlint:standard:class-naming")
internal class V2_1_0_052__CreateAccountCredentialTablesTest : AbstractConfigsDatabaseTest() {
  private lateinit var ctx: DSLContext

  @BeforeEach
  fun beforeEach() {
    val flyway =
      FlywayFactory.create(
        dataSource,
        javaClass.simpleName,
        ConfigsDatabaseMigrator.DB_IDENTIFIER,
        ConfigsDatabaseMigrator.MIGRATION_FILE_LOCATION,
      )
    val configsDbMigrator = ConfigsDatabaseMigrator(database!!, flyway)
    DevDatabaseMigrator(configsDbMigrator, V2_1_0_051__CreateAirbyteReleaseTable().version).createBaseline()
    configsDbMigrator.migrate()
    ctx = dslContext!!
  }

  @AfterEach
  fun afterEach() {
    // The container is shared across tests, so reset the schema to re-run the migration.
    ctx.dropSchemaIfExists("public").cascade().execute()
    ctx.createSchema("public").execute()
    ctx.setSchema("public").execute()
  }

  @Test
  fun `a link needs an existing workspace`() {
    assertThrows<IntegrityConstraintViolationException> {
      ctx.execute(
        "INSERT INTO $ACCOUNT_WORKSPACE_MAPPING_TABLE (workspace_id, account_tenant_id, account_workspace_id) VALUES (?, ?, ?)",
        UUID.randomUUID(),
        UUID.randomUUID(),
        UUID.randomUUID(),
      )
    }
  }

  @Test
  fun `an attempt needs a known status but not an existing workload`() {
    insertAttempt("open")

    assertThrows<IntegrityConstraintViolationException> { insertAttempt("other") }
    assertEquals(1, ctx.fetchCount(ctx.selectFrom(CREDENTIAL_ATTEMPT_TABLE)))
  }

  private fun insertAttempt(status: String) =
    ctx.execute(
      """
      INSERT INTO $CREDENTIAL_ATTEMPT_TABLE
        (id, workload_id, workspace_id, account_tenant_id, account_workspace_id, binding_id, profile_id, operation, status, expires_at)
      VALUES (gen_random_uuid(), 'gone', gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), 'p', 'read', ?, NOW())
      """.trimIndent(),
      status,
    )
}
