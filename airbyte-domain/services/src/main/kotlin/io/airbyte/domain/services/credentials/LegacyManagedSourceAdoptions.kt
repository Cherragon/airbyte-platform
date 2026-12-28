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
import io.airbyte.config.secrets.ConfigWithSecretReferences
import io.airbyte.config.secrets.SecretCoordinate
import io.airbyte.config.secrets.SecretReferenceConfig
import io.airbyte.config.secrets.toInlined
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

  data class SourceExport(
    val configuration: JsonNode,
    val nativeReferences: Map<String, NativeReference>,
  )

  data class NativeReference(
    val coordinate: String,
    val storageId: UUID?,
    val referenceId: UUID,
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
      entry.sourceConfigurationSha256 != inlinedConfigurationDigest(sourceConfiguration) ||
      (operation == CredentialOperation.READ && (entry.connectionId != connectionId || entry.destinationId != destinationId))
    ) {
      throw CredentialBindingRejectedException("The legacy managed source and native connection must be verified for Account cutover.")
    }
  }

  companion object {
    private const val MAX_BYTES = 1024 * 1024

    /**
     * Cutover input is an authoritative source configuration and its native reference metadata,
     * exported as JSON. No secret values are requested or hydrated by this command.
     */
    @JvmStatic
    fun main(args: Array<String>) {
      require(args.size == 1) { "Supply one reference-only source export JSON file." }
      val export: SourceExport = mapper().readValue(readBounded(args.single()))
      println(exportDigest(export))
    }

    fun exportDigest(export: SourceExport): String {
      val references =
        export.nativeReferences.mapValues { (_, ref) ->
          SecretReferenceConfig(SecretCoordinate.fromFullCoordinate(ref.coordinate), ref.storageId, ref.referenceId)
        }
      val configuration = ConfigWithSecretReferences(export.configuration, references).toInlined().value
      return inlinedConfigurationDigest(configuration)
    }

    private fun inlinedConfigurationDigest(configuration: JsonNode): String {
      fun unresolved(node: JsonNode): Boolean =
        (node.isObject && node.has("_secret_reference_id") && !node.has("_secret")) ||
          ((node.isObject || node.isArray) && node.any(::unresolved))
      require(!unresolved(configuration)) { "A native reference in the source export has no coordinate." }
      return ManagedRuntimeInventory.digest(configuration)
    }

    private fun readBounded(file: String): ByteArray =
      Files.newInputStream(Path.of(file)).use { input ->
        input.readNBytes(MAX_BYTES + 1).also {
          require(it.size <= MAX_BYTES) { "The managed source cutover document is too large." }
        }
      }

    private fun mapper(): ObjectMapper =
      ObjectMapper()
        .registerKotlinModule()
        .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
        .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)

    fun load(file: String?): LegacyManagedSourceAdoptions {
      if (file.isNullOrBlank()) return LegacyManagedSourceAdoptions(emptyMap())
      val entries: List<Entry> = mapper().readValue(readBounded(file))
      require(entries.all { Regex("[0-9a-f]{64}").matches(it.sourceConfigurationSha256) })
      val indexed = entries.associateBy { it.sourceId }
      require(indexed.size == entries.size) { "Each legacy managed source must have one verified cutover record." }
      return LegacyManagedSourceAdoptions(indexed)
    }
  }
}
