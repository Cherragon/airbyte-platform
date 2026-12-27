/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.config.secrets

import com.fasterxml.jackson.core.JsonPointer
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import java.util.UUID

class AccountCredentialReferenceTest {
  private val password = AccountCredentialReference(BINDING, RESOURCE, "postgres.login", "password")
  private val username = password.copy(part = "username")
  private val saved = json("""{"host": "db", "username": ${username.toConfigNode()}, "password": ${password.toConfigNode()}}""")

  @Test
  fun `a coordinate round trips`() {
    assertEquals("account:$BINDING/$RESOURCE/postgres.login#password", password.coordinate)
    assertEquals(password, AccountCredentialReference.parse(password.coordinate))
  }

  @Test
  fun `other coordinates are not references`() {
    listOf(
      "airbyte_workspace_1_secret_2_v1",
      "account:my-secret",
      "account:$BINDING#password",
      "account:$BINDING/postgres.login#password",
      "account:$BINDING/$RESOURCE/postgres.login",
      "account:$BINDING/$RESOURCE/postgres.login#",
      " ${password.coordinate}",
      "${password.coordinate}\n",
      "account:${BINDING.toString().uppercase()}/$RESOURCE/postgres.login#password",
    ).forEach { assertNull(AccountCredentialReference.parse(it), it) }
  }

  @Test
  fun `finds references at any depth`() {
    val config = json("""{"a/b": [{"key": ${password.toConfigNode()}}, 1], "other": {"_secret": "airbyte_x_v1"}}""")

    assertEquals(mapOf("/a~1b/0/key" to password), AccountCredentialReferences.find(config).mapKeys { it.key.toString() })
  }

  @Test
  fun `finds references typed as text only when asked`() {
    val config = json("""{"password": "secret_coordinate::${password.coordinate}"}""")

    assertEquals(emptyMap<Any, Any>(), AccountCredentialReferences.find(config))
    assertEquals(listOf(password), AccountCredentialReferences.findInUserInput(config).values.toList())
  }

  @Test
  fun `a config sent back with masks keeps its references`() {
    val masked = AccountCredentialReferences.mask(saved)

    assertEquals(json("""{"host": "db", "username": "**********", "password": "**********"}"""), masked)
    assertEquals(saved, AccountCredentialReferences.restoreUnchanged(saved, masked))
  }

  @Test
  fun `a new value replaces a reference unless every reference is kept`() {
    val incoming = json("""{"host": "new", "username": "someone", "password": "typed"}""")

    assertEquals(incoming, AccountCredentialReferences.restoreUnchanged(saved, incoming))
    assertEquals(
      json("""{"host": "new", "username": ${username.toConfigNode()}, "password": ${password.toConfigNode()}}"""),
      AccountCredentialReferences.restoreAll(saved, incoming),
    )
  }

  @Test
  fun `replacing creates missing objects and leaves the original alone`() {
    val original = json("""{"credentials": "none"}""")
    val pointer = JsonPointer.compile("/credentials/key")

    val replaced = AccountCredentialReferences.replace(original, mapOf(pointer to password.toConfigNode()))

    assertEquals(json("""{"credentials": {"key": ${password.toConfigNode()}}}"""), replaced)
    assertEquals(json("""{"credentials": "none"}"""), original)
  }

  private fun json(text: String): JsonNode = ObjectMapper().readTree(text)

  companion object {
    private val BINDING = UUID.fromString("0b9f5a52-6c0e-4a39-9a53-0c1f4b7f1a01")
    private val RESOURCE = UUID.fromString("018f0000-0000-7000-8000-000000000007")
  }
}
