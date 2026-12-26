/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.data.services

import io.airbyte.data.repositories.entities.DeclarativeManifestImageVersion
import io.airbyte.data.repositories.entities.ManagedRuntimeRelease

interface DeclarativeManifestImageVersionService {
  fun writeDeclarativeManifestImageVersion(declarativeManifestImageVersion: DeclarativeManifestImageVersion): DeclarativeManifestImageVersion

  fun getDeclarativeManifestImageVersionByMajorVersion(majorVersion: Int): DeclarativeManifestImageVersion

  fun listDeclarativeManifestImageVersions(): List<DeclarativeManifestImageVersion>

  fun registerManagedRuntimeRelease(release: ManagedRuntimeRelease): ManagedRuntimeRelease

  fun registerManagedApproval(
    approvalId: String,
    fingerprint: String,
  )
}
