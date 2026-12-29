/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.data.services

import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.airbyte.commons.json.Jsons
import io.airbyte.data.repositories.entities.ManagedRuntimeRelease
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import jakarta.inject.Singleton
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.util.HexFormat
import java.util.UUID

/**
 * Exact non-secret artifact approvals supplied by deployment configuration.
 * The existing upstream default-by-major and remote discovery stay untouched.
 * IDs are immutable in persistence; changing an approval requires a new ID.
 */
data class ManagedConnectorRelease(
  val approvalId: String,
  val definitionId: UUID,
  val sourceImage: String,
  val sourceDigest: String,
  val specSha256: String,
  val manifestSha256: String? = null,
  val runtimeReleaseId: String? = null,
  val profileId: String,
  val profileSha256: String,
  val authenticators: Map<String, String> = emptyMap(),
) {
  fun pinnedSource(): String = "${ManagedRuntimeInventory.qualified(sourceImage)}@$sourceDigest"
}

data class ManagedRuntimeDocument(
  val releases: List<ManagedRuntimeRelease> = emptyList(),
  val connectors: List<ManagedConnectorRelease> = emptyList(),
  val schemaVersion: Int = 1,
  val status: String = "approved",
)

@Singleton
class ManagedRuntimeInventory(
  config: AirbyteCredentialAuthorityConfig,
  private val versions: DeclarativeManifestImageVersionService,
) {
  val document = parse(readInventory(config))
  private val releases = document.releases.associateBy { it.releaseId }
  private val connectorApprovals = document.connectors.associateBy { Triple(it.definitionId, it.sourceImage, it.profileId) }
  private val approvedProfiles = document.connectors.map { Triple(it.definitionId, it.profileId, it.profileSha256) }.toSet()

  // Register idempotently once per process, after migrations are available. Concurrent
  // processes use INSERT ON CONFLICT plus exact persisted identity comparison.
  private val registered: Unit by lazy {
    document.releases.forEach { versions.registerManagedRuntimeRelease(it) }
    document.connectors.forEach { versions.registerManagedApproval(it.approvalId, digest(Jsons.jsonNode(it))) }
  }

  fun register() {
    registered
  }

  fun runtime(id: String): ManagedRuntimeRelease? {
    register()
    return releases[id]
  }

  fun connector(
    definitionId: UUID,
    sourceImage: String,
    profileId: String,
  ): ManagedConnectorRelease? {
    register()
    return connectorApprovals[Triple(definitionId, sourceImage, profileId)]
  }

  fun hasProfile(
    definitionId: UUID,
    profileId: String,
    profileSha256: String,
  ): Boolean {
    register()
    return Triple(definitionId, profileId, profileSha256) in approvedProfiles
  }

  companion object {
    private const val MAX_INVENTORY_BYTES = 8 * 1024 * 1024
    private const val MAX_CONNECTOR_APPROVALS = 20_000

    private val encoder =
      ObjectMapper()
        .registerKotlinModule()
        .enable(
          DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES,
        ).enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
    private val idPattern = Regex("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
    private val semver = Regex("(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)")
    private val digestPattern = Regex("sha256:[0-9a-f]{64}")
    private val hex = Regex("[0-9a-f]{64}")
    private val repository = Regex("(?:[a-z0-9.-]+(?::[0-9]+)?/)?[a-z0-9]+(?:[._-][a-z0-9]+)*(?:/[a-z0-9]+(?:[._-][a-z0-9]+)*)+")
    private val tag = Regex("[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}")
    private val pointerToken = Regex("(?:[^~]|~[01])+")
    private val authenticatorTypes = setOf("OAuthAuthenticator", "SessionTokenAuthenticator", "BearerAuthenticator", "ApiKeyAuthenticator")

    private fun readInventory(config: AirbyteCredentialAuthorityConfig): String {
      if (config.runtimeInventoryFile.isBlank()) return config.runtimeInventory
      require(config.runtimeInventory.isBlank()) { "Configure only one runtime inventory input." }
      return readInventoryFile(config.runtimeInventoryFile)
    }

    fun readInventoryFile(path: String): String =
      Files.newInputStream(Path.of(path)).use { file ->
        val bytes = file.readNBytes(MAX_INVENTORY_BYTES + 1)
        require(bytes.size <= MAX_INVENTORY_BYTES) { "Managed runtime inventory is too large." }
        bytes.decodeToString(throwOnInvalidSequence = true)
      }

    private fun authenticatorRoot(path: String): String? {
      if (!path.startsWith("/streams/") || path.length > 2048) return null
      val parts = path.drop(1).split('/')
      if (parts.any { !pointerToken.matches(it) }) return null
      var last = parts.lastIndex
      while (last > 2 && parts[last - 1] == "authenticators") last -= 2
      if (last < 3 || parts[last] != "authenticator") return null
      return parts.take(last + 1).joinToString("/")
    }

    fun parse(json: String): ManagedRuntimeDocument {
      if (json.isBlank()) return ManagedRuntimeDocument()
      require(json.toByteArray().size <= MAX_INVENTORY_BYTES) { "Managed runtime inventory is too large." }
      val doc: ManagedRuntimeDocument = encoder.readValue(json)
      require(doc.schemaVersion == 1 && doc.status == "approved") { "Only explicitly approved runtime inventory version 1 can be activated." }
      require(doc.connectors.size <= MAX_CONNECTOR_APPROVALS) { "Too many managed connector approvals." }
      require(
        doc.releases
          .map { it.releaseId }
          .distinct()
          .size == doc.releases.size,
      ) { "Duplicate runtime release IDs." }
      val approvalIds = doc.connectors.map { it.approvalId }
      require(approvalIds.all(idPattern::matches) && approvalIds.distinct().size == approvalIds.size) { "Invalid or duplicate approval IDs." }
      doc.releases.forEach { release ->
        require(idPattern.matches(release.releaseId) && release.repository.length <= 512 && repository.matches(release.repository)) {
          "Invalid runtime release ID or OCI repository."
        }
        require(qualified(release.repository) == release.repository) { "Runtime repository must name an explicit registry." }
        require(
          release.version.length <= 64 && semver.matches(release.version) && release.version.substringBefore('.').toIntOrNull() == release.major,
        ) {
          "Runtime major and semantic version disagree."
        }
        require(release.major in 0..7 && digestPattern.matches(release.digest)) { "Unsupported runtime major or invalid digest." }
      }
      val versions = doc.releases.associateBy { it.releaseId }
      require(
        doc.connectors
          .map {
            Triple(it.definitionId, it.sourceImage, it.profileId)
          }.distinct()
          .size == doc.connectors.size,
      ) { "Ambiguous connector approvals." }
      doc.connectors.forEach {
        require(
          idPattern.matches(it.profileId) && digestPattern.matches(it.sourceDigest) && hex.matches(it.specSha256) && hex.matches(it.profileSha256),
        )
        if (it.runtimeReleaseId != null) {
          require(versions[it.runtimeReleaseId]?.major == 7 && it.manifestSha256 != null && hex.matches(it.manifestSha256)) {
            "Managed token connectors require an approved major-7 runtime and manifest digest."
          }
        } else {
          require(it.manifestSha256 == null && it.authenticators.isEmpty()) { "Material approvals must not select a token runtime." }
        }
        val repo = it.sourceImage.substringBeforeLast(':', "")
        val imageTag = it.sourceImage.substringAfterLast(':', "")
        require(repository.matches(repo) && tag.matches(imageTag) && imageTag.lowercase() != "latest") { "Invalid connector release image." }
        require(
          (it.runtimeReleaseId == null || it.authenticators.isNotEmpty()) &&
            it.authenticators.all { (path, type) ->
              authenticatorRoot(path) != null && type in authenticatorTypes
            },
        ) { "Missing or unsupported resolved authenticator approval." }
        val requesterSlots = it.authenticators.keys.map { path -> authenticatorRoot(path) }
        require(requesterSlots.distinct().size == requesterSlots.size) { "Only one authenticator branch per requester may be approved." }
      }
      return doc
    }

    /** Never let the workload registry override redirect a qualified managed image. */
    fun qualified(image: String): String {
      val first = image.substringBefore('/')
      return if ('.' in first || ':' in first || first == "localhost") image else "docker.io/$image"
    }

    /** Canonical object ordering; arrays retain their exact order. Never call on secret config. */
    fun digest(node: JsonNode): String {
      fun canonical(value: JsonNode): JsonNode =
        when {
          value.isObject ->
            encoder.createObjectNode().also { result ->
              value
                .fields()
                .asSequence()
                .sortedBy { it.key }
                .forEach { (key, child) -> result.set<JsonNode>(key, canonical(child)) }
            }
          value.isArray -> encoder.createArrayNode().also { result -> value.forEach { result.add(canonical(it)) } }
          else -> value
        }
      return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(encoder.writeValueAsBytes(canonical(node))))
    }
  }
}
