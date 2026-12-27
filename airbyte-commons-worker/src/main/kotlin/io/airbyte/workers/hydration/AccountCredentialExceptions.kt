/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.workers.hydration

import io.airbyte.commons.json.Jsons
import org.openapitools.client.infrastructure.ClientError
import org.openapitools.client.infrastructure.ClientException

private const val UNPROCESSABLE = 422

/** A connected account could not be used. Messages never contain a secret. */
open class AccountCredentialException(
  message: String,
  cause: Throwable? = null,
) : RuntimeException(message, cause)

/** The account was refused, so its owner has to act. The message is shown to them. */
class AccountRefusedException(
  message: String,
  cause: Throwable? = null,
) : AccountCredentialException(message, cause)

/**
 * The server's explanation when it refuses to run a job with an account that changed since the job was queued.
 * Null for every other error, including a 422 without an explanation for the user.
 */
fun ClientException.refusedAccountMessage(): String? {
  if (statusCode != UNPROCESSABLE) return null
  val problem = ((response as? ClientError<*>)?.body as? String)?.let { Jsons.tryDeserialize(it).orElse(null) }
  return problem?.path("data")?.path("message")?.textValue()
}
