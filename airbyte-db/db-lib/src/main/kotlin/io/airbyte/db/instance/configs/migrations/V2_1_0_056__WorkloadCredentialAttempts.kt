/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.db.instance.configs.migrations

import org.flywaydb.core.api.migration.BaseJavaMigration
import org.flywaydb.core.api.migration.Context
import org.jooq.impl.DSL

/** Durable Account correlation for existing workload attempts. Roll back by dropping the index and columns. */
@Suppress("ktlint:standard:class-naming")
class V2_1_0_056__WorkloadCredentialAttempts : BaseJavaMigration() {
  override fun migrate(context: Context) {
    val ctx = DSL.using(context.connection)
    ctx.execute(
      """
      ALTER TABLE workload
      ADD COLUMN credential_attempts text,
      ADD COLUMN credential_attempts_aborted boolean NOT NULL DEFAULT false,
      ADD COLUMN credential_settlement_after timestamptz
      """.trimIndent(),
    )
    ctx.execute(
      """
      CREATE INDEX workload_credential_settlement_idx ON workload (credential_settlement_after, id)
      WHERE credential_settlement_after IS NOT NULL
        AND (credential_attempts_aborted OR status IN ('success', 'failure', 'cancelled'))
      """.trimIndent(),
    )
  }
}
