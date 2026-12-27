/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.models.credentials

/** The requested use of a connected account is not allowed or cannot work. The message is safe to show. */
class CredentialBindingRejectedException(
  message: String,
) : RuntimeException(message)

/** Why the credential authority refused a request. The messages are safe to show. */
enum class CredentialRefusal(
  val message: String,
) {
  /** This source may not use the account, or its connector is not approved. An account that does not exist looks the same. */
  DENIED("This account may not be used for this source. Check the account and the connector's approval, then try again."),

  /** This workload already has access under other secrets, because it was started twice. Only a new workload gets access. */
  STARTED_TWICE(
    "Airbyte started this job twice, so it was stopped. The account is not the problem. " +
      "A sync tries again by itself. Repeat a connection test or a schema discovery yourself.",
  ),

  /** The authority does not accept the request itself. */
  INVALID("The credential authority did not accept the request."),
}

/** The credential authority refused a request. Repeating the same request will not help. */
class CredentialAuthorityRefusedException(
  val refusal: CredentialRefusal,
) : RuntimeException(refusal.message)

/**
 * The credential authority gave no usable answer. It may have done what it was asked, so only the
 * same request may be repeated.
 */
class CredentialAuthorityUnavailableException(
  message: String,
  cause: Throwable? = null,
) : RuntimeException(message, cause)
