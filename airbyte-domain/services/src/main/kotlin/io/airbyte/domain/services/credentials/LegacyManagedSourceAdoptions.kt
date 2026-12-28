/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.airbyte.data.services.ManagedRuntimeInventory
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialOperation
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID

/** The operator's verified cutover snapshot. The digest covers the exact reference-bearing source config. */
internal class LegacyManagedSourceAdoptions private constructor(
  private val entries: Map<UUID, Entry>,
) {
  data class Entry(
    val sourceId: UUID,
    val workspaceId: UUID,
    val sourceConfigurationSha256: String,
    val connectionId: UUID,
    val destinationId: UUID,
  )

  fun requireAdopted(
    sourceId: UUID,
    workspaceId: UUID,
    sourceConfiguration: JsonNode,
    connectionId: UUID?,
    destinationId: UUID?,
    operation: CredentialOperation,
  ) {
    val entry = entries[sourceId]
    if (entry == null ||
      entry.workspaceId != workspaceId ||
      entry.sourceConfigurationSha256 != ManagedRuntimeInventory.digest(sourceConfiguration) ||
      (operation == CredentialOperation.READ && (entry.connectionId != connectionId || entry.destinationId != destinationId))
    ) {
      throw CredentialBindingRejectedException("The legacy managed source and native connection must be verified for Account cutover.")
    }
  }

  companion object {
    private const val MAX_BYTES = 1024 * 1024

    fun load(file: String?): LegacyManagedSourceAdoptions {
      if (file.isNullOrBlank()) return LegacyManagedSourceAdoptions(emptyMap())
      val bytes = Files.newInputStream(Path.of(file)).use { it.readNBytes(MAX_BYTES + 1) }
      require(bytes.size <= MAX_BYTES) { "The managed source cutover snapshot is too large." }
      val entries: List<Entry> =
        ObjectMapper()
          .registerKotlinModule()
          .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
          .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
          .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
          .readValue(bytes)
      require(entries.all { Regex("[0-9a-f]{64}").matches(it.sourceConfigurationSha256) })
      val indexed = entries.associateBy { it.sourceId }
      require(indexed.size == entries.size) { "Each legacy managed source must have one verified cutover record." }
      return LegacyManagedSourceAdoptions(indexed)
    }
  }
}
