/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.commons.server.handlers.helpers

import io.mockk.every
import io.mockk.mockk

/** Behaves as if no source uses a connected account. */
fun passThroughCredentialBindings(): SourceCredentialBindings =
  mockk {
    every { apply(any(), any(), any(), any()) } answers { arg(2) }
    every { describe(any()) } returns emptyList()
    every { configurationForValidation(any(), any(), any()) } answers { thirdArg() }
  }
