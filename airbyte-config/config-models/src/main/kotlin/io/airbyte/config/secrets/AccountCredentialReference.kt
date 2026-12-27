/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.config.secrets

import com.fasterxml.jackson.core.JsonPointer
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.JsonNodeFactory
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import io.airbyte.commons.constants.AirbyteSecretConstants
import java.util.UUID

private const val COORDINATE_FIELD = "_secret"
private const val COORDINATE_INPUT_PREFIX = "secret_coordinate::"

/** Starts the failure reason of a job whose connected account was refused. Its owner has to act, so it is a configuration error. */
const val ACCOUNT_REFUSED_PREFIX = "The connected account could not be used."

/**
 * Names one part of a credential held by the external credential authority. A saved config carries
 * this in the same `{"_secret": "<coordinate>"}` form as any other external secret, so the
 * credential itself is never stored by Airbyte.
 *
 * The profile says how the connector consumes the credential, and is checked again before a job
 * is given access.
 */
data class AccountCredentialReference(
  val bindingId: UUID,
  val profileId: String,
  val part: String,
) {
  val coordinate: String
    get() = "account:$bindingId/$profileId#$part"

  fun toConfigNode(): JsonNode = JsonNodeFactory.instance.objectNode().put(COORDINATE_FIELD, coordinate)

  companion object {
    private val PATTERN =
      Regex("^account:([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})/([a-z0-9][a-z0-9._-]{0,127})#([A-Za-z0-9][A-Za-z0-9_.-]{0,127})$")

    /** Returns null for every coordinate that is not exactly in this format. */
    fun parse(coordinate: String): AccountCredentialReference? =
      PATTERN.matchEntire(coordinate)?.destructured?.let { (bindingId, profileId, part) ->
        AccountCredentialReference(UUID.fromString(bindingId), profileId, part)
      }
  }
}

/**
 * Finds and rewrites [AccountCredentialReference]s anywhere in a connector config.
 *
 * These do not use the connector's schema, because a referenced field is not always declared
 * secret there. A database username is one example.
 */
object AccountCredentialReferences {
  /** Every reference in the config, by its location. */
  fun find(config: JsonNode?): Map<JsonPointer, AccountCredentialReference> =
    buildMap {
      walk(config) { pointer, node ->
        referenceIn(node)?.let { put(pointer, it) }
      }
    }

  /**
   * As [find], plus the `secret_coordinate::` text form a caller can type into a field. Used to
   * refuse references that did not come from a checked binding.
   */
  fun findInUserInput(config: JsonNode?): Map<JsonPointer, AccountCredentialReference> =
    buildMap {
      walk(config) { pointer, node ->
        (referenceIn(node) ?: referenceInText(node))?.let { put(pointer, it) }
      }
    }

  /** Platform metadata, never part of a managed connector's input or public connector spec. */
  const val ADMISSION_CONTEXT = "__credential_admission"

  fun withoutAdmissionContext(config: JsonNode): JsonNode =
    if (config.has(ADMISSION_CONTEXT)) {
      config.deepCopy<ObjectNode>().also { it.remove(ADMISSION_CONTEXT) }
    } else {
      config
    }

  /** Replaces every reference with the mask that already means "keep the stored value". */
  fun mask(config: JsonNode): JsonNode =
    withoutAdmissionContext(replace(config, find(config).mapValues { TextNode.valueOf(AirbyteSecretConstants.SECRETS_MASK) }))

  /** Puts back the persisted reference wherever the incoming config carries its mask or its unchanged coordinate. */
  fun restoreUnchanged(
    persisted: JsonNode?,
    incoming: JsonNode,
  ): JsonNode {
    val unchanged =
      find(persisted).filter { (pointer, reference) ->
        val node = incoming.at(pointer)
        node.asText() == AirbyteSecretConstants.SECRETS_MASK || referenceInText(node) == reference
      }
    return replace(incoming, unchanged.mapValues { (pointer, _) -> persisted!!.at(pointer) })
  }

  /** Puts back every persisted reference, whatever value the incoming config carries there. */
  fun restoreAll(
    persisted: JsonNode?,
    incoming: JsonNode,
  ): JsonNode {
    val restored = replace(incoming, find(persisted).mapValues { (pointer, _) -> persisted!!.at(pointer) })
    val metadata = persisted?.get(ADMISSION_CONTEXT) ?: return restored
    return restored.deepCopy<ObjectNode>().also { it.set<JsonNode>(ADMISSION_CONTEXT, metadata.deepCopy<JsonNode>()) }
  }

  /** Returns a copy of the config with the given values in place, creating parent objects as needed. */
  fun replace(
    config: JsonNode,
    values: Map<JsonPointer, JsonNode>,
  ): JsonNode {
    if (values.isEmpty()) return config
    val copy = config.deepCopy<JsonNode>()
    values.forEach { (pointer, value) -> set(copy, pointer, value) }
    return copy
  }

  /** Returns a copy of the config without the given fields. */
  fun remove(
    config: JsonNode,
    fields: Collection<JsonPointer>,
  ): JsonNode {
    if (fields.isEmpty()) return config
    val copy = config.deepCopy<JsonNode>()
    fields.forEach { pointer -> (copy.at(pointer.head()) as? ObjectNode)?.remove(pointer.last().matchingProperty) }
    return copy
  }

  private fun set(
    root: JsonNode,
    pointer: JsonPointer,
    value: JsonNode,
  ) {
    var parent = root
    var remaining = pointer
    while (!remaining.tail().matches()) {
      val child = childOf(parent, remaining)
      parent =
        if (child == null || !child.isContainerNode) {
          check(parent is ObjectNode) { "Cannot set a credential field at $pointer" }
          parent.putObject(remaining.matchingProperty)
        } else {
          child
        }
      remaining = remaining.tail()
    }
    when (parent) {
      is ObjectNode -> parent.set<JsonNode>(remaining.matchingProperty, value)
      is ArrayNode -> {
        check(parent.has(remaining.matchingIndex)) { "Cannot set a credential field at $pointer" }
        parent.set(remaining.matchingIndex, value)
      }
      else -> error("Cannot set a credential field at $pointer")
    }
  }

  private fun childOf(
    parent: JsonNode,
    pointer: JsonPointer,
  ): JsonNode? = if (parent.isArray) parent.get(pointer.matchingIndex) else parent.get(pointer.matchingProperty)

  private fun referenceIn(node: JsonNode): AccountCredentialReference? =
    node.get(COORDINATE_FIELD)?.takeIf { it.isTextual }?.let { AccountCredentialReference.parse(it.asText()) }

  private fun referenceInText(node: JsonNode): AccountCredentialReference? =
    node
      .takeIf { it.isTextual && it.asText().startsWith(COORDINATE_INPUT_PREFIX) }
      ?.let { AccountCredentialReference.parse(it.asText().removePrefix(COORDINATE_INPUT_PREFIX)) }

  private fun walk(
    node: JsonNode?,
    pointer: JsonPointer = JsonPointer.empty(),
    visit: (JsonPointer, JsonNode) -> Unit,
  ) {
    if (node == null) return
    visit(pointer, node)
    when {
      node.isObject -> node.fields().forEach { (name, child) -> walk(child, pointer.appendProperty(name), visit) }
      node.isArray -> node.forEachIndexed { index, child -> walk(child, pointer.appendIndex(index), visit) }
    }
  }
}
