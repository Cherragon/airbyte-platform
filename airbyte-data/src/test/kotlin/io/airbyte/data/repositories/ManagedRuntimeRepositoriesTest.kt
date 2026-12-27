/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.data.repositories

import io.airbyte.data.repositories.entities.ManagedRuntimeRelease
import io.airbyte.data.services.DeclarativeManifestImageVersionService
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

internal class ManagedRuntimeRepositoriesTest : AbstractConfigRepositoryTest() {

  @AfterEach
  fun cleanUp() {
    jooqDslContext.execute(
      "TRUNCATE managed_runtime_release, managed_runtime_approval CASCADE",
    )
  }

  @Test
  fun `managed releases and approval IDs are immutable and idempotent`() {
    val service = context.getBean(DeclarativeManifestImageVersionService::class.java)
    val release = ManagedRuntimeRelease("cdk-753", 7, "7.53.0", "registry.example/runtime", "sha256:${"a".repeat(64)}")
    assertEquals(release, service.registerManagedRuntimeRelease(release))
    assertEquals(release, service.registerManagedRuntimeRelease(release))
    assertThrows<IllegalStateException> { service.registerManagedRuntimeRelease(release.copy(digest = "sha256:${"b".repeat(64)}")) }
    service.registerManagedApproval("approved-1", "c".repeat(64))
    service.registerManagedApproval("approved-1", "c".repeat(64))
    assertThrows<IllegalStateException> { service.registerManagedApproval("approved-1", "d".repeat(64)) }
  }
}
