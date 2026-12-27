/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.commons.io

import java.io.IOException
import java.io.InputStream
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit

/**
 * Reads the whole body of a response from [java.net.http.HttpClient], and closes it when that takes longer than [limit].
 *
 * The timeout of a request ends when the headers arrive. Without this, a server that stops half way through the body
 * holds up the caller for ever.
 *
 * @throws IOException if the body is late, broken off or larger than [maxBytes]
 */
fun InputStream.readWithin(
  limit: Duration,
  maxBytes: Int,
): ByteArray {
  // Closing the stream from another thread wakes up a read that is waiting.
  val tooLate = CompletableFuture.runAsync({ close() }, CompletableFuture.delayedExecutor(limit.toMillis(), TimeUnit.MILLISECONDS))
  try {
    val bytes = readNBytes(maxBytes + 1)
    if (bytes.size > maxBytes) throw IOException("The body is larger than $maxBytes bytes.")
    return bytes
  } finally {
    tooLate.cancel(false)
  }
}
