/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.audit.logging.provider

import io.airbyte.commons.json.Jsons
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import java.util.UUID

class AccountWorkspaceMappingAuditProviderTest {
  private val provider = AccountWorkspaceMappingAuditProvider()

  @Test
  fun `records which workspaces were linked`() {
    val link =
      mapOf(
        "workspaceId" to UUID.randomUUID().toString(),
        "accountTenantId" to UUID.randomUUID().toString(),
        "accountWorkspaceId" to UUID.randomUUID().toString(),
      )

    assertEquals(Jsons.jsonNode(link), Jsons.deserialize(provider.generateSummaryFromRequest(link + ("other" to "value"))))
    assertEquals(AuditProvider.EMPTY_SUMMARY, provider.generateSummaryFromRequest(null))
  }
}
