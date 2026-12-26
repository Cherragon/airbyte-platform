/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.db.instance.configs.migrations

import org.flywaydb.core.api.migration.BaseJavaMigration
import org.flywaydb.core.api.migration.Context
import org.jooq.impl.DSL

/** Persist settlement intent before a remote call; pending attempts remain discoverable after restart. */
@Suppress("ktlint:standard:class-naming")
class V2_1_0_053__PersistCredentialSettlementIntent : BaseJavaMigration() {
  override fun migrate(context: Context) {
    val ctx = DSL.using(context.connection)
    ctx.execute("ALTER TABLE credential_attempt DROP CONSTRAINT credential_attempt_status_check")
    ctx.execute(
      """
      ALTER TABLE credential_attempt ADD CONSTRAINT credential_attempt_status_check
        CHECK (status IN ('open', 'cancel_pending', 'settle_pending', 'settled', 'canceled', 'expired'))
      """.trimIndent(),
    )
    // A second initializer cannot create a competing grant while the preceding one is open or ambiguous.
    ctx.execute(
      """
      CREATE UNIQUE INDEX credential_attempt_one_active_binding_idx
        ON credential_attempt (workload_id, binding_id, profile_id)
        WHERE status IN ('open', 'cancel_pending', 'settle_pending')
      """.trimIndent(),
    )
    ctx.execute(
      """
      CREATE INDEX credential_attempt_pending_idx ON credential_attempt (updated_at)
        WHERE status IN ('cancel_pending', 'settle_pending')
      """.trimIndent(),
    )
  }
}
