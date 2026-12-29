/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.databind.JsonNode
import io.airbyte.commons.json.Jsons
import io.airbyte.config.secrets.AccountCredentialReferences
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialScope
import java.util.UUID

/** Correlation supplied by the owner of the connection. It is never an authorization grant. */
internal data class CredentialSourceContext(
  val account: CredentialScope,
  val connectionId: UUID,
  val definitionId: UUID,
  val groups: Map<String, UUID>,
  val expectedMaterial: Map<String, Map<String, JsonNode>>,
  val trustedProvisioning: Boolean = false,
) {
  fun validate(
    definition: UUID?,
    bindings: Collection<UUID>,
  ) {
    if (definitionId != definition || groups.values.toSet() != bindings.toSet() || groups.size != bindings.size) {
      rejected()
    }
  }

  fun toNode(): JsonNode =
    Jsons.jsonNode(
      buildMap {
        if (trustedProvisioning) put("trusted_provisioning", true)
        putAll(
          mapOf(
            "tenant_id" to account.tenantId,
            "workspace_id" to account.workspaceId,
            "connection_id" to connectionId,
            "definition_id" to definitionId,
            "groups" to groups,
            "expected_material" to expectedMaterial,
          ),
        )
      },
    )

  companion object {
    private val GROUP = Regex("[A-Za-z0-9_]{1,64}")
    private val fields = setOf("tenant_id", "workspace_id", "connection_id", "definition_id", "groups", "expected_material", "trusted_provisioning")

    fun read(config: JsonNode): CredentialSourceContext {
      val node = config.path(AccountCredentialReferences.ADMISSION_CONTEXT)
      if (!node.isObject || node.fieldNames().asSequence().any { it !in fields }) rejected()
      val groups = node.path("groups")
      if (!groups.isObject || groups.isEmpty) rejected()
      val parsed =
        groups.fields().asSequence().associate { (group, id) ->
          if (!GROUP.matches(group)) rejected()
          group to uuid(id)
        }
      if (parsed.values.toSet().size != parsed.size) rejected()
      val expected = node.path("expected_material")
      if (!expected.isMissingNode && !expected.isObject) rejected()
      val material =
        expected.fields().asSequence().associate { (profile, parts) ->
          if (!parts.isObject || parts.fields().asSequence().any { (_, value) -> !value.isTextual || value.asText().isBlank() }) rejected()
          profile to parts.fields().asSequence().associate { (part, value) -> part to value }
        }
      val trust = node.path("trusted_provisioning")
      if (!trust.isMissingNode && !trust.isBoolean) rejected()
      return CredentialSourceContext(
        CredentialScope(uuid(node.path("tenant_id")), uuid(node.path("workspace_id"))),
        uuid(node.path("connection_id")),
        uuid(node.path("definition_id")),
        parsed,
        material,
        trust.asBoolean(false),
      )
    }

    private fun uuid(node: JsonNode): UUID {
      val value = node.textValue() ?: rejected()
      val parsed = runCatching { UUID.fromString(value) }.getOrElse { rejected() }
      if (parsed.toString() != value || parsed == UUID(0, 0)) rejected()
      return parsed
    }

    private fun rejected(): Nothing = throw CredentialBindingRejectedException("Missing or inconsistent credential connection correlation.")
  }
}
