/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.models.credentials

/** The requested use of a connected account is not allowed or cannot work. The message is safe to show. */
class CredentialBindingRejectedException(
  message: String,
) : RuntimeException(message)

/** The workspace is already linked to another workspace of the credential authority, which is permanent. */
class AccountWorkspaceMappingConflictException :
  RuntimeException("This workspace is already linked to another workspace of the account service. A link cannot be changed.")

/** Why the credential authority refused a request. The messages are safe to show. */
enum class CredentialRefusal(
  val message: String,
) {
  /** This workspace may not use the account. An account that does not exist looks the same. */
  DENIED("The account service does not allow this account to be used. Reconnect the account there, then try again."),

  /** The account, or the permission to use it, is no longer as it was described. */
  CHANGED("The connected account changed in the meantime. Try again."),

  /** The authority knows the account, but someone must complete its details or change a limit first. */
  NOT_READY("The account service cannot allow this yet. Check the account's details and the access limits there, then try again."),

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
