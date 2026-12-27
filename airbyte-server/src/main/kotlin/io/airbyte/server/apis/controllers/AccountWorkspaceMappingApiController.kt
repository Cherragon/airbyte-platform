/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.server.apis.controllers

import io.airbyte.api.problems.model.generated.ProblemMessageData
import io.airbyte.api.problems.model.generated.ProblemResourceData
import io.airbyte.api.problems.throwable.generated.ResourceNotFoundProblem
import io.airbyte.api.problems.throwable.generated.StateConflictProblem
import io.airbyte.api.server.generated.apis.AccountWorkspaceMappingsApi
import io.airbyte.api.server.generated.models.AccountWorkspaceMapping
import io.airbyte.commons.annotation.AuditLogging
import io.airbyte.commons.annotation.AuditLoggingProvider
import io.airbyte.commons.auth.route.AuthorizeOperation
import io.airbyte.commons.auth.route.RouteAccessPolicy
import io.airbyte.commons.server.scheduling.AirbyteTaskExecutors
import io.airbyte.domain.models.WorkspaceId
import io.airbyte.domain.models.credentials.AccountWorkspace
import io.airbyte.domain.models.credentials.AccountWorkspaceMappingConflictException
import io.airbyte.domain.services.credentials.AccountWorkspaceMappingService
import io.airbyte.server.auth.AccountWorkspaceMappingRule
import io.micronaut.http.annotation.Body
import io.micronaut.http.annotation.Controller
import io.micronaut.scheduling.annotation.ExecuteOn
import io.micronaut.security.annotation.Secured
import io.micronaut.security.rules.SecurityRule

@Controller
@Secured(SecurityRule.IS_AUTHENTICATED)
open class AccountWorkspaceMappingApiController(
  private val accountWorkspaceMappingService: AccountWorkspaceMappingService,
) : AccountWorkspaceMappingsApi {
  @ExecuteOn(AirbyteTaskExecutors.IO)
  @AuthorizeOperation(
    access = RouteAccessPolicy.PROTECTED,
    rule = AccountWorkspaceMappingRule::class,
  )
  @AuditLogging(provider = AuditLoggingProvider.ACCOUNT_WORKSPACE_MAPPING)
  override fun setAccountWorkspaceMapping(
    @Body accountWorkspaceMapping: AccountWorkspaceMapping,
  ): AccountWorkspaceMapping {
    val linked =
      try {
        accountWorkspaceMappingService.set(
          WorkspaceId(accountWorkspaceMapping.workspaceId),
          AccountWorkspace(accountWorkspaceMapping.accountTenantId, accountWorkspaceMapping.accountWorkspaceId),
        )
      } catch (e: AccountWorkspaceMappingConflictException) {
        throw StateConflictProblem(ProblemMessageData().message(e.message))
      }
    if (!linked) {
      throw ResourceNotFoundProblem(
        ProblemResourceData().resourceType("workspace").resourceId(accountWorkspaceMapping.workspaceId.toString()),
      )
    }
    return accountWorkspaceMapping
  }
}
