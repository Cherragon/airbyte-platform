/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.db.instance.configs.migrations

import org.flywaydb.core.api.migration.BaseJavaMigration
import org.flywaydb.core.api.migration.Context
import org.jooq.impl.DSL

/**
 * Keeps the whole request that opened an attempt, and what the authority recorded about it.
 *
 * Ending an attempt needs the first six columns exactly as they were sent. Rows from before do not have
 * them and nothing can supply them, so those rows wait for their expiry. The digest is of a random
 * 32-byte secret, which is not stored.
 *
 * Reversible with a follow-up migration that drops the columns.
 */
@Suppress("ktlint:standard:class-naming")
class V2_1_0_056__CredentialAttemptIdentityAndReceipt : BaseJavaMigration() {
  override fun migrate(context: Context) {
    val ctx = DSL.using(context.connection)
    ctx.execute(
      """
      ALTER TABLE credential_attempt
        ADD COLUMN operation_id UUID,
        ADD COLUMN resource_id UUID,
        ADD COLUMN installation_id UUID,
        ADD COLUMN deployment_epoch UUID,
        ADD COLUMN authority_version VARCHAR(256),
        ADD COLUMN authentication_digest VARCHAR(64) CHECK (authentication_digest ~ '^[0-9a-f]{64}$'),
        ADD COLUMN receipt_status VARCHAR(32) CHECK (receipt_status IN ('admitted', 'settled', 'canceled', 'expired')),
        ADD COLUMN receipt_generation BIGINT CHECK (receipt_generation >= 0),
        ADD COLUMN receipt_expires_at TIMESTAMPTZ,
        ADD CONSTRAINT credential_attempt_identity_check
          CHECK (num_nonnulls(operation_id, resource_id, installation_id, deployment_epoch, authority_version, authentication_digest) IN (0, 6)),
        ADD CONSTRAINT credential_attempt_receipt_check
          CHECK ((receipt_status IS NULL) = (receipt_generation IS NULL))
      """.trimIndent(),
    )
  }
}
