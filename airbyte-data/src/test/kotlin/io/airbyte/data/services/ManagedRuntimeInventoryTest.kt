/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.data.services

import io.airbyte.commons.json.Jsons
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

class ManagedRuntimeInventoryTest {
  @Test
  fun `builder projects cannot be approved`() {
    assertEquals(ManagedRuntimeDocument(), ManagedRuntimeInventory.parse("""{"releases":[],"connectors":[]}"""))
    assertThrows<Exception> { ManagedRuntimeInventory.parse("""{"releases":[],"connectors":[],"builder":[]}""") }
  }

  @Test
  fun `canonical identity independent of key order but not array order`() {
    assertEquals(
      ManagedRuntimeInventory.digest(Jsons.deserialize("""{"a":1,"b":[2,3]}""")),
      ManagedRuntimeInventory.digest(Jsons.deserialize("""{"b":[2,3],"a":1}""")),
    )
    assertNotEquals(
      ManagedRuntimeInventory.digest(Jsons.deserialize("""{"a":1,"b":[2,3]}""")),
      ManagedRuntimeInventory.digest(Jsons.deserialize("""{"a":1,"b":[3,2]}""")),
    )
  }
}
