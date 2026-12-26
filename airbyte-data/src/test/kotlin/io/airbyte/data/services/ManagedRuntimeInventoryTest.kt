/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.data.services

import io.airbyte.commons.json.Jsons
import io.airbyte.data.repositories.entities.ManagedRuntimeRelease
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import io.mockk.mockk
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.UUID

class ManagedRuntimeInventoryTest {
  private val workspace = UUID(1, 1)
  private val project = UUID(2, 2)
  private val manifest = Jsons.deserialize("""{"version":"7.0.0","type":"DeclarativeSource"}""")
  private val spec = Jsons.emptyObject()
  private val runtime = ManagedRuntimeRelease("cdk-753", 7, "7.53.0", "registry.example/runtime", "sha256:${"a".repeat(64)}")
  private val approval =
    ManagedBuilderRelease(
      "builder-approval",
      workspace,
      project,
      ManagedRuntimeInventory.digest(manifest),
      ManagedRuntimeInventory.digest(spec),
      runtime.releaseId,
    )

  @Test
  fun `builder publication and base image resolve the same exact release`() {
    val inventory = inventory()
    assertEquals(approval, inventory.approvedBuilder(workspace, project, manifest, spec))
    assertEquals(runtime, inventory.approvedBuilder(workspace, project, manifest, spec)?.let { inventory.runtime(it.runtimeReleaseId) })
    assertNull(inventory.approvedBuilder(UUID.randomUUID(), project, manifest, spec))
    assertThrows<IllegalStateException> {
      inventory.approvedBuilder(workspace, project, Jsons.emptyObject(), spec)
    }
    assertThrows<IllegalStateException> {
      inventory.approvedBuilder(workspace, project, manifest, Jsons.deserialize("""{"changed":true}"""))
    }
  }

  @Test
  fun `identical manifests in separate projects resolve independently`() {
    val other = runtime.copy(releaseId = "cdk-754", version = "7.54.0", digest = "sha256:${"b".repeat(64)}")
    val otherProject = UUID.randomUUID()
    val inventory =
      inventory(
        listOf(runtime, other),
        listOf(
          approval,
          approval.copy(
            approvalId = "other",
            projectId = otherProject,
            runtimeReleaseId = other.releaseId,
          ),
        ),
      )
    assertEquals(runtime.releaseId, inventory.approvedBuilder(workspace, project, manifest, spec)?.runtimeReleaseId)
    assertEquals(other.releaseId, inventory.approvedBuilder(workspace, otherProject, manifest, spec)?.runtimeReleaseId)
    assertNull(inventory.approvedBuilder(workspace, UUID.randomUUID(), manifest, spec))
  }

  @Test
  fun `canonical identity independent of key order but not array order`() {
    assertEquals(
      ManagedRuntimeInventory.digest(Jsons.deserialize("""{"a":1,"b":[2,3]}""")),
      ManagedRuntimeInventory.digest(Jsons.deserialize("""{"b":[2,3],"a":1}""")),
    )
    org.junit.jupiter.api.Assertions.assertNotEquals(
      ManagedRuntimeInventory.digest(Jsons.deserialize("""{"a":1,"b":[2,3]}""")),
      ManagedRuntimeInventory.digest(Jsons.deserialize("""{"a":1,"b":[3,2]}""")),
    )
  }

  private fun inventory(
    releases: List<ManagedRuntimeRelease> = listOf(runtime),
    approvals: List<ManagedBuilderRelease> = listOf(approval),
  ): ManagedRuntimeInventory =
    ManagedRuntimeInventory(
      AirbyteCredentialAuthorityConfig(runtimeInventory = Jsons.serialize(ManagedRuntimeDocument(releases = releases, builder = approvals))),
      mockk<DeclarativeManifestImageVersionService>(relaxed = true),
    )
}
