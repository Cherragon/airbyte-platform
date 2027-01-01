/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.db.instance.jobs.migrations

import org.flywaydb.core.api.migration.BaseJavaMigration
import org.flywaydb.core.api.migration.Context
import org.jooq.impl.DSL

/** Adds delivery state for opt-in terminal SYNC notifications. */
@Suppress("ktlint:standard:class-naming")
class V2_1_0_004__AddJobNotificationDelivery : BaseJavaMigration() {
  override fun migrate(context: Context) {
    val ctx = DSL.using(context.connection)
    ctx.execute(
      """
      CREATE TABLE job_notification_delivery (
        job_id bigint NOT NULL REFERENCES jobs(id),
        target_id uuid NOT NULL,
        target_fingerprint text NOT NULL,
        event_id text NOT NULL,
        organization_id uuid,
        workspace_id uuid NOT NULL,
        connection_id uuid NOT NULL,
        job_status job_status NOT NULL CHECK (job_status IN ('succeeded', 'failed', 'cancelled')),
        payload text,
        created_at timestamptz NOT NULL DEFAULT now(),
        last_attempt_at timestamptz,
        next_attempt_at timestamptz,
        delivered_at timestamptz,
        state text NOT NULL CHECK (state IN ('pending', 'delivering', 'delivered', 'exhausted')),
        next_transport text NOT NULL CHECK (next_transport IN ('webhook', 'kafka')),
        attempt_count integer NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
        webhook_status text NOT NULL DEFAULT 'not_attempted'
          CHECK (webhook_status IN ('not_attempted', 'failed', 'unknown', 'acknowledged')),
        webhook_attempts integer NOT NULL DEFAULT 0 CHECK (webhook_attempts >= 0),
        webhook_last_attempt_at timestamptz,
        kafka_status text NOT NULL DEFAULT 'not_attempted'
          CHECK (kafka_status IN ('not_attempted', 'failed', 'unknown', 'acknowledged')),
        kafka_attempts integer NOT NULL DEFAULT 0 CHECK (kafka_attempts >= 0),
        kafka_last_attempt_at timestamptz,
        lease_token uuid,
        lease_until timestamptz,
        delivered_via text CHECK (delivered_via IN ('webhook', 'kafka')),
        last_error_code text,
        PRIMARY KEY (job_id, target_id),
        UNIQUE (target_id, event_id),
        CONSTRAINT job_notification_delivery_payload_check
          CHECK (state = 'exhausted' OR (payload IS NOT NULL AND organization_id IS NOT NULL)),
        CONSTRAINT job_notification_delivery_lease_check
          CHECK ((state = 'delivering' AND lease_token IS NOT NULL AND lease_until IS NOT NULL)
            OR (state <> 'delivering' AND lease_token IS NULL AND lease_until IS NULL)),
        CONSTRAINT job_notification_delivery_ack_check
          CHECK ((state = 'delivered' AND delivered_via IS NOT NULL AND delivered_at IS NOT NULL)
            OR (state <> 'delivered' AND delivered_via IS NULL AND delivered_at IS NULL))
      )
      """.trimIndent(),
    )
    ctx.execute(
      """
      CREATE INDEX job_notification_delivery_pending_idx
        ON job_notification_delivery (target_id, next_attempt_at, job_id)
        WHERE state = 'pending'
      """.trimIndent(),
    )
    ctx.execute(
      """
      CREATE INDEX job_notification_delivery_lease_idx
        ON job_notification_delivery (target_id, lease_until, job_id)
        WHERE state = 'delivering'
      """.trimIndent(),
    )
  }
}
