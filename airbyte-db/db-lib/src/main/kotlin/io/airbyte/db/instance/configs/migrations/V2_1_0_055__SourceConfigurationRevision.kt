/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.db.instance.configs.migrations

import org.flywaydb.core.api.migration.BaseJavaMigration
import org.flywaydb.core.api.migration.Context
import org.jooq.impl.DSL

/** Non-secret revision, advanced by every write of the actor configuration. */
@Suppress("ktlint:standard:class-naming")
class V2_1_0_055__SourceConfigurationRevision : BaseJavaMigration() {
  override fun migrate(context: Context) {
    val ctx = DSL.using(context.connection)
    ctx.execute("ALTER TABLE actor ADD COLUMN configuration_revision UUID NOT NULL DEFAULT gen_random_uuid()")
    ctx.execute(
      """
      CREATE FUNCTION advance_actor_configuration_revision() RETURNS trigger AS $$
      BEGIN
        NEW.configuration_revision := gen_random_uuid();
        RETURN NEW;
      END;
      $$ LANGUAGE plpgsql
      """.trimIndent(),
    )
    ctx.execute(
      """
      CREATE TRIGGER actor_configuration_revision BEFORE UPDATE OF configuration ON actor
      FOR EACH ROW EXECUTE FUNCTION advance_actor_configuration_revision()
      """.trimIndent(),
    )
  }
}
