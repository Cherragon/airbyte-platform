/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.commons.security

import java.security.KeyStore
import java.security.cert.CertificateFactory
import javax.net.ssl.SSLContext
import javax.net.ssl.TrustManagerFactory

/** Builds TLS settings that trust a private certificate authority. */
object TrustedCertificates {
  /** Trusts only the PEM certificates given. Certificate and host name checks stay on. */
  fun sslContext(pem: String): SSLContext {
    val certificates = CertificateFactory.getInstance("X.509").generateCertificates(pem.byteInputStream())
    require(certificates.isNotEmpty()) { "No certificates found" }
    val store = KeyStore.getInstance(KeyStore.getDefaultType()).apply { load(null) }
    certificates.forEachIndexed { index, certificate -> store.setCertificateEntry("trusted-$index", certificate) }
    val trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm()).apply { init(store) }
    return SSLContext.getInstance("TLS").apply { init(null, trust.trustManagers, null) }
  }
}
