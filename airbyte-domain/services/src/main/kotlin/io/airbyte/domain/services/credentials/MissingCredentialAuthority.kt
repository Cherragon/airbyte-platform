/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import io.airbyte.domain.models.credentials.AccountWorkspace
import io.airbyte.domain.models.credentials.CredentialAttemptIdentity
import io.airbyte.domain.models.credentials.CredentialAttemptOpening
import io.airbyte.domain.models.credentials.CredentialAttemptReceipt
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialBindingDescription
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import io.micronaut.context.annotation.Context
import io.micronaut.context.annotation.Requires
import java.util.UUID

/** Stands in when no adapter is selected. Stops startup if one was, but this build does not have it. */
@Context
@Requires(missingBeans = [CredentialAuthority::class])
class MissingCredentialAuthority(
  config: AirbyteCredentialAuthorityConfig,
) : CredentialAuthority {
  init {
    check(config.adapter.isBlank() || config.delegated) { "This build has no credential authority adapter named ${config.adapter}." }
  }

  override fun describe(
    account: AccountWorkspace,
    bindingId: UUID,
  ): CredentialBindingDescription? = unavailable()

  override fun open(opening: CredentialAttemptOpening): CredentialAttemptReceipt = unavailable()

  override fun end(
    identity: CredentialAttemptIdentity,
    canceled: Boolean,
  ): CredentialAttemptReceipt = unavailable()

  private fun unavailable(): Nothing = throw CredentialAuthorityUnavailableException("No credential authority is configured.")
}
