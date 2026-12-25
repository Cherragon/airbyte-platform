/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.server.auth

import io.airbyte.api.problems.throwable.generated.BadRequestProblem
import io.airbyte.api.server.generated.models.AccountWorkspaceMapping
import io.airbyte.commons.auth.roles.AuthRoleConstants
import io.airbyte.commons.auth.route.OperationInput
import io.airbyte.commons.auth.route.OperationRule
import io.micronaut.security.authentication.Authentication
import jakarta.inject.Singleton

/** A workspace's link decides whose accounts it can use, so only an instance admin can change it. */
@Singleton
class AccountWorkspaceMappingRule(
  private val permissions: OperationPermissions,
) : OperationRule {
  override fun readInput(args: Array<out Any?>): OperationInput {
    if (args.singleOrNull() !is AccountWorkspaceMapping) throw BadRequestProblem()
    return MetadataOperationInput
  }

  override fun authorize(
    caller: Authentication,
    input: OperationInput,
  ) {
    permissions.requireGlobal(caller, setOf(AuthRoleConstants.ADMIN), setOf(OperationCaller.USER, OperationCaller.SERVICE_ACCOUNT))
  }
}
