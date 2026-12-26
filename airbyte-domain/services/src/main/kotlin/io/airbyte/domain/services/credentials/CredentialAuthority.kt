/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import io.airbyte.domain.models.credentials.AccountWorkspace
import io.airbyte.domain.models.credentials.CredentialAuthorityRefusedException
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialBindingDescription
import io.airbyte.domain.models.credentials.CredentialOperation
import java.time.OffsetDateTime
import java.util.UUID

/**
 * The control side of the external service that owns connected accounts and their secrets.
 *
 * Nothing here returns a secret. Jobs collect secrets and tokens themselves, using an attempt
 * opened through this interface.
 *
 * Every method throws [CredentialAuthorityRefusedException] when the authority says no, and
 * [CredentialAuthorityUnavailableException] when it could not answer.
 */
interface CredentialAuthority {
  /** Describes a connected account, or returns null if this workspace cannot see one with that ID. */
  fun describe(
    account: AccountWorkspace,
    bindingId: UUID,
  ): CredentialBindingDescription?

  /** Lets the holder of the secret behind [authenticationDigest] use one credential until [expiresAt]. */
  fun open(
    account: AccountWorkspace,
    bindingId: UUID,
    attemptId: UUID,
    operation: CredentialOperation,
    operationId: UUID,
    authenticationDigest: String,
    expiresAt: OffsetDateTime,
  )

  /**
   * Ends an attempt. Ending one that has already ended succeeds.
   *
   * @return false if the authority does not know the attempt. A request to open it may still be on its way.
   */
  fun end(
    account: AccountWorkspace,
    attemptId: UUID,
    canceled: Boolean,
  ): Boolean
}
