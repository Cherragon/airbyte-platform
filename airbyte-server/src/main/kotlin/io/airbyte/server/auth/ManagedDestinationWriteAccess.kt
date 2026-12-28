/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.server.auth

import io.airbyte.api.problems.throwable.generated.ForbiddenProblem
import io.micronaut.security.utils.SecurityService
import jakarta.inject.Singleton

/** Passes the existing provisioner privilege to the destination persistence boundary. */
@Singleton
class ManagedDestinationWriteAccess(
  private val security: SecurityService?,
  private val permissions: OperationPermissions,
) {
  fun allowed(): Boolean {
    val caller = security?.authentication?.orElse(null) ?: return false
    return try {
      permissions.requireManagedSourceProvisioner(caller)
      true
    } catch (_: ForbiddenProblem) {
      false
    }
  }
}
