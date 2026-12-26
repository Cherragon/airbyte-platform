/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.db.instance.configs.migrations

import io.airbyte.db.factory.FlywayFactory
import io.airbyte.db.instance.configs.AbstractConfigsDatabaseTest
import io.airbyte.db.instance.configs.ConfigsDatabaseMigrator
import io.airbyte.db.instance.development.DevDatabaseMigrator
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Test
import java.util.UUID

@Suppress("ktlint:standard:class-naming")
internal class V2_1_0_055__SourceConfigurationRevisionTest : AbstractConfigsDatabaseTest() {
  @Test
  fun `existing actors receive a revision and only configuration writes advance it`() {
    val flyway =
      FlywayFactory.create(
        dataSource,
        javaClass.simpleName,
        ConfigsDatabaseMigrator.DB_IDENTIFIER,
        ConfigsDatabaseMigrator.MIGRATION_FILE_LOCATION,
      )
    val migrator = ConfigsDatabaseMigrator(database!!, flyway)
    DevDatabaseMigrator(migrator, V2_1_0_054__ManagedRuntimeRelease().version).createBaseline()
    val ctx = dslContext!!
    val organization = UUID.randomUUID()
    val workspace = UUID.randomUUID()
    val definition = UUID.randomUUID()
    val actor = UUID.randomUUID()
    ctx.execute("INSERT INTO organization (id, name, email) VALUES (?, 'test', 'test@example.com')", organization)
    ctx.execute(
      "INSERT INTO workspace (id, name, slug, initial_setup_complete, organization_id, dataplane_group_id) VALUES (?, 'test', ?, true, ?, (SELECT id FROM dataplane_group LIMIT 1))",
      workspace,
      workspace.toString(),
      organization,
    )
    ctx.execute("INSERT INTO actor_definition (id, name, actor_type) VALUES (?, 'test', 'source')", definition)
    ctx.execute(
      "INSERT INTO actor (id, workspace_id, actor_definition_id, name, configuration, actor_type) VALUES (?, ?, ?, 'test', '{}'::jsonb, 'source')",
      actor,
      workspace,
      definition,
    )
    migrator.migrate()

    fun revision() = ctx.fetchValue("SELECT configuration_revision FROM actor WHERE id = ?", actor)
    val initial = revision()
    assertNotNull(initial)
    ctx.execute("UPDATE actor SET name = 'renamed' WHERE id = ?", actor)
    assertEquals(initial, revision())
    ctx.execute("""UPDATE actor SET configuration = '{"changed":true}'::jsonb WHERE id = ?""", actor)
    val changed = revision()
    assertNotEquals(initial, changed)
    ctx.execute("UPDATE actor SET configuration = '{}'::jsonb WHERE id = ?", actor)
    val restored = revision()
    assertNotEquals(initial, restored)
    assertNotEquals(changed, restored)
    ctx.execute("UPDATE actor SET configuration = configuration WHERE id = ?", actor)
    assertNotEquals(restored, revision())
  }
}
