/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.db.instance.configs.migrations

import io.airbyte.db.instance.DatabaseConstants.ACCOUNT_WORKSPACE_MAPPING_TABLE
import io.airbyte.db.instance.DatabaseConstants.CREDENTIAL_ATTEMPT_TABLE
import io.github.oshai.kotlinlogging.KotlinLogging
import org.flywaydb.core.api.migration.BaseJavaMigration
import org.flywaydb.core.api.migration.Context
import org.jooq.impl.DSL

private val log = KotlinLogging.logger {}

/**
 * Creates the tables used to run connectors with credentials held by an external authority.
 *
 * account_workspace_mapping says which authority tenant and workspace an Airbyte workspace acts as.
 * credential_attempt records each job's temporary access so it can be ended when the job finishes.
 * It never holds a secret or a digest of one. It does not reference workload, because an attempt
 * must still be ended after its workload row is purged.
 *
 * Reversible with a follow-up migration that drops both tables.
 */
@Suppress("ktlint:standard:class-naming")
class V2_1_0_052__CreateAccountCredentialTables : BaseJavaMigration() {
  override fun migrate(context: Context) {
    log.info { "Running migration: ${javaClass.simpleName}" }
    val ctx = DSL.using(context.connection)
    ctx.execute(
      """
      CREATE TABLE $ACCOUNT_WORKSPACE_MAPPING_TABLE (
        workspace_id UUID PRIMARY KEY REFERENCES workspace(id) ON DELETE CASCADE,
        account_tenant_id UUID NOT NULL,
        account_workspace_id UUID NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
      """.trimIndent(),
    )
    ctx.execute(
      """
      CREATE TABLE $CREDENTIAL_ATTEMPT_TABLE (
        id UUID PRIMARY KEY,
        workload_id VARCHAR(256) NOT NULL,
        workspace_id UUID NOT NULL,
        account_tenant_id UUID NOT NULL,
        account_workspace_id UUID NOT NULL,
        binding_id UUID NOT NULL,
        profile_id VARCHAR(128) NOT NULL,
        operation VARCHAR(32) NOT NULL,
        status VARCHAR(32) NOT NULL,
        expires_at TIMESTAMPTZ NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        CONSTRAINT credential_attempt_status_check CHECK (status IN ('open', 'settled', 'canceled', 'expired'))
      )
      """.trimIndent(),
    )
    ctx.execute(
      "CREATE INDEX credential_attempt_open_workload_idx ON $CREDENTIAL_ATTEMPT_TABLE (workload_id) WHERE status = 'open'",
    )
  }
}
