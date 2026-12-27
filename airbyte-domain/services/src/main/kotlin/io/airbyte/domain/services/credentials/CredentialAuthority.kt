/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import io.airbyte.domain.models.credentials.AccountWorkspace
import io.airbyte.domain.models.credentials.CredentialAttemptIdentity
import io.airbyte.domain.models.credentials.CredentialAttemptOpening
import io.airbyte.domain.models.credentials.CredentialAttemptReceipt
import io.airbyte.domain.models.credentials.CredentialAuthorityRefusedException
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialBindingDescription
import java.util.UUID

/**
 * The control side of the external service that owns connected accounts and their secrets.
 *
 * Nothing here returns a secret. Jobs collect secrets and tokens themselves, using an attempt
 * opened through this interface.
 *
 * `airbyte.credential-authority.adapter` selects the implementation. This repository has one for the
 * test fixture. A deployment adds its own by putting a bean on the classpath.
 *
 * Every method throws [CredentialAuthorityRefusedException] when the authority says no, and
 * [CredentialAuthorityUnavailableException] when it is not known what the authority did.
 */
interface CredentialAuthority {
  /** Describes a connected account, or returns null if this workspace may not use one with that ID. */
  fun describe(
    account: AccountWorkspace,
    bindingId: UUID,
  ): CredentialBindingDescription?

  /**
   * Lets the holder of the secret behind the digest use one credential until the attempt expires.
   *
   * The receipt says what the authority has recorded. An attempt that was ended before stays ended.
   */
  fun open(opening: CredentialAttemptOpening): CredentialAttemptReceipt

  /** Ends an attempt, even one that was never opened. One that has already ended keeps its status. */
  fun end(
    identity: CredentialAttemptIdentity,
    canceled: Boolean,
  ): CredentialAttemptReceipt
}
