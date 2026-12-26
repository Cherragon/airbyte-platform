/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.db.instance.configs.migrations

import org.flywaydb.core.api.migration.BaseJavaMigration
import org.flywaydb.core.api.migration.Context
import org.jooq.impl.DSL

@Suppress("ktlint:standard:class-naming")
class V2_1_0_054__ManagedRuntimeRelease : BaseJavaMigration() {
  override fun migrate(context: Context) {
    val ctx = DSL.using(context.connection)
    ctx.execute(
      """
      CREATE TABLE managed_runtime_release (
        release_id VARCHAR(128) PRIMARY KEY,
        major INTEGER NOT NULL CHECK (major >= 0),
        version VARCHAR(64) NOT NULL,
        repository VARCHAR(512) NOT NULL,
        digest VARCHAR(71) NOT NULL CHECK (digest ~ '^sha256:[0-9a-f]{64}$')
      )
      """.trimIndent(),
    )
    ctx.execute("ALTER TABLE actor_definition_version ADD COLUMN managed_runtime_pin JSONB")
    ctx.execute(
      """
      CREATE TABLE managed_runtime_approval (
        approval_id VARCHAR(128) PRIMARY KEY,
        fingerprint VARCHAR(64) NOT NULL CHECK (fingerprint ~ '^[0-9a-f]{64}$')
      )
      """.trimIndent(),
    )
  }
}
