/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.server.auth

import io.airbyte.api.problems.throwable.generated.BadRequestProblem
import io.airbyte.api.problems.throwable.generated.ForbiddenProblem
import io.airbyte.api.server.generated.models.AccountWorkspaceMapping
import io.airbyte.commons.server.authorization.RoleResolver
import io.airbyte.config.Permission
import io.airbyte.config.Permission.PermissionType
import io.airbyte.data.services.PermissionService
import io.micronaut.security.authentication.Authentication
import io.mockk.every
import io.mockk.mockk
import org.junit.jupiter.api.Assertions.assertDoesNotThrow
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import java.util.UUID

class AccountWorkspaceMappingRuleTest {
  private val grants = mockk<PermissionService>()
  private val rule = AccountWorkspaceMappingRule(OperationPermissions(grants, RoleResolver(mockk(), mockk(), mockk(), mockk()), true))
  private val body = AccountWorkspaceMapping(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID())

  @Test
  fun `only an instance admin may link a workspace, not its own admin`() {
    val input = rule.readInput(arrayOf(body))
    every { grants.getPermissionsByAuthUserId("admin") } returns listOf(Permission().withPermissionType(PermissionType.INSTANCE_ADMIN))
    every { grants.getPermissionsByAuthUserId("workspace-admin") } returns
      listOf(Permission().withPermissionType(PermissionType.WORKSPACE_ADMIN).withWorkspaceId(body.workspaceId))

    assertDoesNotThrow { rule.authorize(Authentication.build("admin"), input) }
    assertThrows(ForbiddenProblem::class.java) { rule.authorize(Authentication.build("workspace-admin"), input) }
  }

  @Test
  fun `only a link is accepted as input`() {
    assertThrows(BadRequestProblem::class.java) { rule.readInput(emptyArray()) }
    assertThrows(BadRequestProblem::class.java) { rule.readInput(arrayOf(body.workspaceId)) }
  }
}
