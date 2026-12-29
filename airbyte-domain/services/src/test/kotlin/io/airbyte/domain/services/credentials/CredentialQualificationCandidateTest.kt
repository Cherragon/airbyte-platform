/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.databind.node.ObjectNode
import io.airbyte.commons.json.Jsons
import io.airbyte.data.services.ManagedRuntimeInventory
import io.airbyte.domain.models.credentials.CredentialProfile
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

class CredentialQualificationCandidateTest {
  private val golden = Jsons.deserialize(checkNotNull(javaClass.getResource("/credentials/cq-version-1-golden.json")).readText())

  private val approvedRuntimes =
    Jsons.serialize(mapOf("releases" to listOf(golden.path("candidate").path("runtime")), "connectors" to emptyList<Any>()))

  @Test
  fun `CDK and Platform agree on typed profile and selected Gmail approval hashes`() {
    val candidate = CredentialQualificationCandidate.validate(golden.path("candidate").toString(), approvedRuntimes)
    assertEquals("gmail.oauth-338f5d2d8111", candidate.connector.approvalId)
    assertEquals(golden.path("typedConnectorSha256").textValue(), ManagedRuntimeInventory.digest(Jsons.jsonNode(candidate.connector)))
    for (entry in golden.path("profiles")) {
      val profile = Jsons.deserialize(entry.path("profile").toString(), CredentialProfile::class.java)
      assertEquals(entry.path("sha256").textValue(), ManagedRuntimeInventory.digest(Jsons.jsonNode(profile)))
    }
  }

  @Test
  fun `candidate does not activate and edited auth branch fails verification`() {
    val candidate = golden.path("candidate").deepCopy<ObjectNode>()
    assertThrows<Exception> { ManagedRuntimeInventory.parse(candidate.toString()) }

    val selectors = candidate.path("selectors") as ObjectNode
    selectors.put("/credentials/auth_type", "Service")
    assertThrows<IllegalArgumentException> { CredentialQualificationCandidate.validate(candidate.toString(), approvedRuntimes) }
  }

  @Test
  fun `a renewable candidate must match the entire approved runtime tuple`() {
    val candidate = golden.path("candidate")
    assertThrows<IllegalArgumentException> { CredentialQualificationCandidate.validate(candidate.toString()) }
    for ((field, changed) in mapOf(
      "digest" to "sha256:${"b".repeat(64)}",
      "repository" to "example.com/runtime",
      "version" to "7.53.101",
    )) {
      val forged = candidate.deepCopy<ObjectNode>()
      (forged.path("runtime") as ObjectNode).put(field, changed)
      assertThrows<IllegalArgumentException> { CredentialQualificationCandidate.validate(forged.toString(), approvedRuntimes) }
    }
    assertThrows<IllegalArgumentException> {
      CredentialQualificationCandidate.validate(candidate.toString(), """{"releases":[],"connectors":[]}""")
    }
  }
}
