/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.data.services.impls.data

import io.airbyte.data.repositories.DeclarativeManifestImageVersionRepository
import io.airbyte.data.repositories.ManagedRuntimeReleaseRepository
import io.airbyte.data.repositories.entities.DeclarativeManifestImageVersion
import io.airbyte.data.repositories.entities.ManagedRuntimeRelease
import io.airbyte.data.services.DeclarativeManifestImageVersionService
import jakarta.inject.Singleton

@Singleton
class DeclarativeManifestImageVersionServiceDataImpl(
  private val repository: DeclarativeManifestImageVersionRepository,
  private val managedRepository: ManagedRuntimeReleaseRepository,
) : DeclarativeManifestImageVersionService {
  override fun writeDeclarativeManifestImageVersion(
    declarativeManifestImageVersion: DeclarativeManifestImageVersion,
  ): DeclarativeManifestImageVersion {
    if (repository.existsById(declarativeManifestImageVersion.majorVersion)) {
      return repository.update(declarativeManifestImageVersion)
    }
    return repository.save(declarativeManifestImageVersion)
  }

  override fun getDeclarativeManifestImageVersionByMajorVersion(majorVersion: Int): DeclarativeManifestImageVersion =
    repository.findById(majorVersion).orElseThrow {
      IllegalStateException("No declarative manifest image version found in database for major version $majorVersion")
    }

  override fun listDeclarativeManifestImageVersions(): List<DeclarativeManifestImageVersion> = repository.findAll()

  override fun registerManagedRuntimeRelease(release: ManagedRuntimeRelease): ManagedRuntimeRelease {
    managedRepository.register(release.releaseId, release.major, release.version, release.repository, release.digest)
    val persisted = managedRepository.findById(release.releaseId).orElseThrow()
    check(persisted == release) { "Managed runtime release ID ${release.releaseId} cannot be reused for a different artifact." }
    return persisted
  }

  override fun registerManagedApproval(
    approvalId: String,
    fingerprint: String,
  ) {
    managedRepository.registerApproval(approvalId, fingerprint)
    check(managedRepository.approvalFingerprint(approvalId) == fingerprint) {
      "Managed approval ID $approvalId cannot be reused for a different release."
    }
  }
}
