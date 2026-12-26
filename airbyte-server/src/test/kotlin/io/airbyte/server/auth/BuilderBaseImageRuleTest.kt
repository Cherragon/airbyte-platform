/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.server.auth

import io.airbyte.api.problems.throwable.generated.BadRequestProblem
import io.airbyte.api.server.generated.models.DeclarativeManifestRequestBody
import io.airbyte.commons.json.Jsons
import io.airbyte.domain.models.auth.AuthorizationResourceNotFoundException
import io.airbyte.domain.models.auth.WorkspaceAndOrganization
import io.airbyte.domain.services.auth.AuthorizationDataService
import io.airbyte.domain.services.auth.BuilderAuthorizationDataService
import io.micronaut.security.authentication.Authentication
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.UUID

class BuilderBaseImageRuleTest {
  private val data = mockk<AuthorizationDataService>()
  private val projects = mockk<BuilderAuthorizationDataService>(relaxed = true)
  private val permissions = mockk<OperationPermissions>(relaxed = true)
  private val metadata = mockk<AuthenticatedMetadataRule>(relaxed = true)
  private val rule = BuilderBaseImageRule(data, projects, permissions, metadata)
  private val workspace = UUID.randomUUID()
  private val project = UUID.randomUUID()
  private val caller = Authentication.build("user")
  private val manifest = Jsons.emptyObject()

  @Test
  fun `unscoped request keeps metadata policy and never selects a saved project`() {
    val input = rule.readInput(arrayOf(DeclarativeManifestRequestBody(manifest = manifest)))
    assertEquals(MetadataOperationInput, input)
    rule.authorize(caller, input)
    verify(exactly = 1) { metadata.authorize(caller, input) }
    verify(exactly = 0) { projects.saved(any(), any()) }
  }

  @Test
  fun `partial scope is rejected and foreign projects cannot select an approved runtime`() {
    assertThrows<BadRequestProblem> {
      rule.readInput(arrayOf(DeclarativeManifestRequestBody(manifest = manifest, workspaceId = workspace)))
    }
    val input =
      rule.readInput(
        arrayOf(
          DeclarativeManifestRequestBody(
            manifest = manifest,
            workspaceId = workspace,
            builderProjectId = project,
            spec = Jsons.emptyObject(),
          ),
        ),
      )
    assertEquals(BuilderSavedInput(workspace, project), input)
    val owner = WorkspaceAndOrganization(workspace, UUID.randomUUID())
    every { data.workspaceAndOrganization(workspace) } returns owner
    every { projects.saved(project, workspace) } throws AuthorizationResourceNotFoundException()
    assertThrows<AuthorizationResourceNotFoundException> { rule.authorize(caller, input) }
    verify { permissions.requireWorkspaces(caller, listOf(owner), sourceWriteRoles, organizationCallers) }
  }
}
