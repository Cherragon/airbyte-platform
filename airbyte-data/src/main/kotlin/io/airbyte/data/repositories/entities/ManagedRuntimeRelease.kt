/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.data.repositories.entities

import io.micronaut.data.annotation.Id
import io.micronaut.data.annotation.MappedEntity

/** Immutable managed runtime identity, deliberately separate from the upstream per-major default. */
@MappedEntity("managed_runtime_release")
data class ManagedRuntimeRelease(
  @field:Id val releaseId: String,
  val major: Int,
  val version: String,
  val repository: String,
  val digest: String,
) {
  fun image(): String = "$repository:$version@$digest"
}
