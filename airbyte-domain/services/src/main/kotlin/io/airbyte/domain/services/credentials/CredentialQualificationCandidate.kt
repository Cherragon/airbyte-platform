/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.module.kotlin.readValue
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.airbyte.commons.json.Jsons
import io.airbyte.data.repositories.entities.ManagedRuntimeRelease
import io.airbyte.data.services.ManagedConnectorRelease
import io.airbyte.data.services.ManagedRuntimeDocument
import io.airbyte.data.services.ManagedRuntimeInventory
import io.airbyte.domain.models.credentials.CredentialDeliveryMode
import io.airbyte.domain.models.credentials.CredentialProfile
import java.nio.file.Files
import java.nio.file.Path

/** A candidate is review input. Only an operator-authored approved inventory activates a release. */
data class CredentialQualificationCandidate(
  val schemaVersion: Int,
  val status: String,
  val profile: CredentialProfile,
  val connector: ManagedConnectorRelease,
  val runtime: ManagedRuntimeRelease? = null,
  val evidence: String,
  val selectors: Map<String, JsonNode> = emptyMap(),
) {
  companion object {
    private const val MAX_CANDIDATE_BYTES = 256 * 1024

    private val mapper =
      ObjectMapper()
        .registerKotlinModule()
        .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
        .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)

    @JvmStatic
    fun main(args: Array<String>) {
      require(args.size == 1) { "Supply one qualification candidate JSON file." }
      val json =
        Files.newInputStream(Path.of(args.single())).use { input ->
          val bytes = input.readNBytes(MAX_CANDIDATE_BYTES + 1)
          require(bytes.size <= MAX_CANDIDATE_BYTES) { "Connector qualification candidate is too large." }
          bytes.decodeToString(throwOnInvalidSequence = true)
        }
      val candidate = validate(json)
      println(candidate.connector.approvalId)
    }

    fun validate(json: String): CredentialQualificationCandidate {
      require(json.toByteArray().size <= MAX_CANDIDATE_BYTES) { "Connector qualification candidate is too large." }
      val candidate: CredentialQualificationCandidate = mapper.readValue(json)
      require(candidate.schemaVersion == 1 && candidate.status == "candidate")
      require(candidate.evidence in setOf("inspected", "fixture-qualified", "provider-qualified"))
      CredentialProfileCatalogue.validate(candidate.profile)
      val release = candidate.connector
      val profile = candidate.profile
      require(release.definitionId == profile.sourceDefinitionId && release.profileId == profile.id)
      require(release.profileSha256 == ManagedRuntimeInventory.digest(Jsons.jsonNode(profile)))
      require(
        candidate.selectors.all { (path, value) ->
          profile.constantFields.containsKey(path) && Jsons.jsonNode(profile.constantFields.getValue(path)) == value
        },
      )
      val hasSelectedBranch = release.authenticators.keys.any { "/authenticator/authenticators/" in it }
      require(!hasSelectedBranch || candidate.selectors.isNotEmpty())
      require((profile.mode == CredentialDeliveryMode.RENEWABLE_TOKEN) == (candidate.runtime != null))
      require(release.runtimeReleaseId == candidate.runtime?.releaseId)

      // Match the measured approval ID. Material release payloads omit these optional fields.
      val approvalPayload: ObjectNode = Jsons.jsonNode(release).deepCopy()
      approvalPayload.remove("approvalId")
      if (candidate.runtime == null) {
        approvalPayload.remove(listOf("runtimeReleaseId", "manifestSha256", "authenticators"))
      }
      require(release.approvalId == "${profile.id}-${ManagedRuntimeInventory.digest(approvalPayload).take(12)}")
      ManagedRuntimeInventory.parse(Jsons.serialize(ManagedRuntimeDocument(listOfNotNull(candidate.runtime), listOf(release))))
      return candidate
    }
  }
}
