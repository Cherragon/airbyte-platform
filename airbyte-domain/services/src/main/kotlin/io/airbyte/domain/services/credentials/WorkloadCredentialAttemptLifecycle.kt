/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import io.airbyte.commons.json.Jsons
import io.airbyte.data.repositories.WorkloadCredentialAttemptRecord
import io.airbyte.data.repositories.WorkloadCredentialAttemptRepository
import io.airbyte.domain.models.credentials.CredentialAuthorityRefusedException
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialRefusal
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import io.github.oshai.kotlinlogging.KotlinLogging
import io.grpc.Deadline
import jakarta.inject.Singleton
import java.time.Instant
import java.util.UUID
import java.util.concurrent.TimeUnit

private val log = KotlinLogging.logger {}

/** Account identity and expiry are frozen before the first RPC, including for an uncertain response. */
internal data class CredentialAttemptIntent(
  val expiresAt: Long,
  val attempts: List<AccountAttempt>,
)

@Singleton
class WorkloadCredentialAttemptLifecycle(
  private val config: AirbyteCredentialAuthorityConfig,
  private val persistence: WorkloadCredentialAttemptRepository,
  private val account: AccountCredentialAttempts,
) {
  internal fun open(
    workloadId: String,
    organizationId: UUID?,
    proposed: CredentialAttemptIntent,
  ): CredentialAttemptIntent {
    val stored =
      persistence.reserve(workloadId, organizationId, Jsons.serialize(proposed))
        ?: throw CredentialAuthorityRefusedException(CredentialRefusal.STARTED_TWICE)
    val intent = decode(stored)
    val sameRequest =
      intent.attempts.size == proposed.attempts.size &&
        intent.attempts.zip(proposed.attempts).all { (saved, requested) ->
          saved == requested.copy(identity = requested.identity.copy(attemptId = saved.identity.attemptId))
        }
    if (!sameRequest) {
      throw CredentialAuthorityRefusedException(CredentialRefusal.STARTED_TWICE)
    }
    try {
      if (intent.expiresAt <= Instant.now().toEpochMilli()) throw CredentialAuthorityRefusedException(CredentialRefusal.DENIED)
      val deadline = Deadline.after(12, TimeUnit.SECONDS)
      for (attempt in intent.attempts) {
        account.establish(attempt, intent.expiresAt, deadline)
      }
    } catch (e: CredentialAuthorityRefusedException) {
      abort(workloadId, organizationId)
      throw e
    }
    if (!persistence.isOpen(workloadId, organizationId)) {
      settleTerminal(workloadId, organizationId)
      throw CredentialAuthorityRefusedException(CredentialRefusal.STARTED_TWICE)
    }
    return intent
  }

  fun abort(
    workloadId: String,
    organizationId: UUID?,
  ) {
    persistence.abort(workloadId, organizationId)
    settleTerminal(workloadId, organizationId)
  }

  fun settleTerminal(
    workloadId: String,
    organizationId: UUID?,
  ) {
    if (!config.enabled) return
    persistence.pending(workloadId, organizationId)?.let(::settle)
  }

  /** Native sync IDs begin with the Airbyte connection UUID followed by an underscore. */
  fun hasUnfinishedSync(connectionId: UUID): Boolean = persistence.hasUnfinishedSync("${connectionId}_")

  fun recoverTerminalAttempts() {
    if (!config.enabled) return
    persistence.claimPending(4).forEach(::settle)
  }

  private fun settle(record: WorkloadCredentialAttemptRecord) {
    val intent = decode(record)
    val status = if (record.status == "success" && !record.credentialAttemptsAborted) AccountAttemptStatus.SETTLED else AccountAttemptStatus.CANCELED
    var acknowledged = true
    val deadline = Deadline.after(12, TimeUnit.SECONDS)
    for (attempt in intent.attempts) {
      try {
        account.settle(attempt.identity, status, deadline)
      } catch (_: CredentialAuthorityRefusedException) {
        acknowledged = false
        log.warn { "Account refused credential settlement for workload ${record.id}." }
      } catch (_: CredentialAuthorityUnavailableException) {
        acknowledged = false
        log.warn { "Account settlement must be retried for workload ${record.id}." }
      }
    }
    if (acknowledged) persistence.complete(record.id, record.organizationId)
  }

  private fun decode(record: WorkloadCredentialAttemptRecord): CredentialAttemptIntent =
    Jsons.deserialize(record.credentialAttempts, CredentialAttemptIntent::class.java)
}
