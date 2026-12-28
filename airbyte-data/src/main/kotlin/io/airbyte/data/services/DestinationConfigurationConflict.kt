/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.data.services

class DestinationConfigurationConflict : RuntimeException("The destination configuration or managed relationship changed. Reload and retry.")
