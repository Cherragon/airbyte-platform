/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.models.credentials

/** The requested use of a connected account is not allowed or cannot work. The message is safe to show. */
class CredentialBindingRejectedException(
  message: String,
) : RuntimeException(message)

/** The credential authority refused a request. Retrying will not help. The message is safe to show. */
class CredentialAuthorityRefusedException(
  val status: Int,
  message: String,
) : RuntimeException(message)

/** The credential authority could not be reached or is not ready. Retrying may help. */
class CredentialAuthorityUnavailableException(
  message: String,
  cause: Throwable? = null,
) : RuntimeException(message, cause)
