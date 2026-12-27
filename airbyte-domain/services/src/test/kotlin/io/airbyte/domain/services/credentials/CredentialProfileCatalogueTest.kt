/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import io.airbyte.commons.json.Jsons
import io.airbyte.config.ActorDefinitionVersion
import io.airbyte.config.JobConfig
import io.airbyte.config.JobSyncConfig
import io.airbyte.config.RefreshConfig
import io.airbyte.config.SourceConnection
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialDeliveryMode
import io.airbyte.domain.models.credentials.CredentialMaterialType
import io.airbyte.domain.models.credentials.CredentialMaterialValueFormat
import io.airbyte.domain.services.secrets.SecretReferenceService
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import io.micronaut.context.BeanProvider
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID

class CredentialProfileCatalogueTest {
  private val catalogue = catalogue(ENABLED)

  private val valid =
    """
    - id: example.key
      sourceDefinitionId: $POSTGRES
      provider: example
      kind: api_key
      mode: MATERIAL
      secretFields:
        /api_key: value
    """.trimIndent()

  @Test
  fun `only object API key profiles request the object representation`() {
    val objectProfile =
      valid + "\n  materialFieldTypes:\n    /api_key: OBJECT" +
        "\n  materialValidationValues:\n    /api_key:\n      type: service_account\n      project_id: fixture"
    val parsed = CredentialProfileCatalogue.parse(objectProfile).single()
    assertEquals(CredentialMaterialValueFormat.JSON_OBJECT, parsed.materialValueFormat())
    assertEquals(CredentialMaterialValueFormat.NATIVE, parsed.copy(kind = "username_password").materialValueFormat())
    val scalar = CredentialProfileCatalogue.parse(valid).single()
    assertEquals(CredentialMaterialValueFormat.NATIVE, scalar.materialValueFormat())
    assertEquals(false, Jsons.jsonNode(scalar).has("materialValidationValues"))
    assertEquals(false, Jsons.jsonNode(scalar).has("materialValueFormat"))
    assertEquals(true, Jsons.jsonNode(parsed).has("materialValidationValues"))
    assertThrows<IllegalArgumentException> {
      CredentialProfileCatalogue.parse(valid + "\n  materialFieldTypes:\n    /api_key: OBJECT")
    }
    assertThrows<IllegalArgumentException> {
      CredentialProfileCatalogue.parse(objectProfile.replace("type: service_account", "_secret: account:$BINDING/example.key#value"))
    }
  }

  @Test
  fun `the bundled profiles load`() {
    assertEquals(CredentialDeliveryMode.MATERIAL, catalogue.find("postgres.login")?.mode)
    assertEquals(CredentialDeliveryMode.RENEWABLE_TOKEN, catalogue.find("gmail.oauth")?.mode)
  }

  @Test
  fun `the joint proof uses the bundled profiles and one JSON credential of each form`() {
    val joint =
      CredentialProfileCatalogue
        .parse(Files.readString(Path.of("../../tools/credential-fixture/joint/profiles.yaml")))
        .associateBy { it.id }
    val bundled = CredentialProfileCatalogue.parse(checkNotNull(javaClass.getResource("/credential-profiles.yaml")).readText())

    // The digest of a profile is part of its approval, so a copy that differs would be another profile.
    assertEquals(bundled, bundled.map { joint[it.id] })
    val text = joint.getValue("bigquery.service-account")
    assertEquals(mapOf("/credentials_json" to CredentialMaterialType.JSON_STRING), text.materialFieldTypes)
    assertEquals(CredentialMaterialValueFormat.NATIVE, text.materialValueFormat())
    val document = joint.getValue("elasticsearch.authentication")
    assertEquals(mapOf("/authenticationMethod" to CredentialMaterialType.OBJECT), document.materialFieldTypes)
    assertEquals(CredentialMaterialValueFormat.JSON_OBJECT, document.materialValueFormat())
  }

  @Test
  fun `a service without a database can create it while the feature is off`() {
    val catalogue =
      CredentialProfileCatalogue(
        AirbyteCredentialAuthorityConfig(),
        BeanProvider { error("There is no database.") },
        BeanProvider { error("There is no database.") },
      )

    assertNull(catalogue.find("postgres.login"))
  }

  @Test
  fun `bad approvals stop startup while the feature is on`() {
    assertThrows<IllegalStateException> {
      CredentialProfileCatalogue(ENABLED, BeanProvider { error("Bad approvals.") }, null as BeanProvider<SecretReferenceService>?)
    }
  }

  @Test
  fun `nothing loads while the feature is off`() {
    assertNull(CredentialProfileCatalogue(AirbyteCredentialAuthorityConfig()).find("postgres.login"))
  }

  @Test
  fun `only exact registered profiles are approved`() {
    assertEquals(true, catalogue.supportsProfile(GMAIL, "gmail.oauth"))
    assertEquals(false, catalogue.supportsProfile(POSTGRES, "gmail.oauth"))
    assertEquals(false, catalogue(ENABLED.copy(runtimeInventory = "")).supportsProfile(GMAIL, "gmail.oauth"))
  }

  @Test
  fun `queued managed jobs reject changed connector release runtime or binding`() {
    val source =
      SourceConnection()
        .withSourceId(UUID.randomUUID())
        .withWorkspaceId(UUID.randomUUID())
        .withSourceDefinitionId(catalogue.find("gmail.oauth")!!.sourceDefinitionId)
        .withConfiguration(using("gmail.oauth"))
    val version = credentialVersion(GMAIL)
    val image = "airbyte/source-gmail:1"
    val selection = catalogue.jobSelection(source, version, image)
    assertEquals(RUNTIME_IMAGE, catalogue.verifyJobSelection(selection, source, version, image)?.path("runtimeImage")?.textValue())
    assertThrows<CredentialBindingRejectedException> { catalogue.verifyJobSelection(null, source, version, image) }
    assertThrows<CredentialBindingRejectedException> { catalogue.verifyJobSelection(selection, source, version, "airbyte/source-gmail:2") }
    assertThrows<CredentialBindingRejectedException> {
      catalogue.verifyJobSelection(selection, source, ActorDefinitionVersion().withVersionId(UUID.randomUUID()), image)
    }
    val anotherRuntime = catalogue(ENABLED.copy(runtimeInventory = ENABLED.runtimeInventory.replace("7.53.0", "7.54.0")))
    assertThrows<CredentialBindingRejectedException> { anotherRuntime.verifyJobSelection(selection, source, version, image) }
    source.configuration = Jsons.emptyObject()
    assertThrows<CredentialBindingRejectedException> { catalogue.verifyJobSelection(selection, source, version, image) }
    assertNull(catalogue.verifyJobSelection(null, source, version, image))
  }

  @Test
  fun `queued read fences every persisted configuration revision even when account references are unchanged`() {
    val source =
      SourceConnection()
        .withSourceId(UUID.randomUUID())
        .withWorkspaceId(UUID.randomUUID())
        .withSourceDefinitionId(GMAIL)
        .withConfiguration(using("gmail.oauth"))
    val version = credentialVersion(GMAIL)
    val image = "airbyte/source-gmail:1"
    assertThrows<CredentialBindingRejectedException> { catalogue.jobSelection(source, version, image, true) }
    val originalRevision = UUID.randomUUID().toString()
    source.setAdditionalProperty("configurationRevision", originalRevision)
    val selection = catalogue.jobSelection(source, version, image, true)
    assertEquals(originalRevision, selection?.path("configurationRevision")?.textValue())
    assertEquals(selection, catalogue.verifyJobSelection(selection, source, version, image, true))
    source.setAdditionalProperty("configurationRevision", UUID.randomUUID().toString())
    assertThrows<CredentialBindingRejectedException> { catalogue.verifyJobSelection(selection, source, version, image, true) }
    // Even an ABA change must be refused; a new revision never adopts an old job.
    source.setAdditionalProperty("configurationRevision", UUID.randomUUID().toString())
    assertThrows<CredentialBindingRejectedException> { catalogue.verifyJobSelection(selection, source, version, image, true) }
    source.configuration = Jsons.emptyObject()
    assertNull(catalogue.jobSelection(source, version, image, true))
  }

  @Test
  fun `a selection still matches after it was stored with its job`() {
    for ((definition, profile, image) in listOf(
      Triple(POSTGRES, "postgres.login", "airbyte/source-postgres:3"),
      Triple(GMAIL, "gmail.oauth", "airbyte/source-gmail:1"),
    )) {
      val source =
        SourceConnection()
          .withSourceId(UUID.randomUUID())
          .withWorkspaceId(UUID.randomUUID())
          .withSourceDefinitionId(definition)
          .withConfiguration(using(profile))
      source.setAdditionalProperty("configurationRevision", UUID.randomUUID().toString())
      val version = credentialVersion(definition)
      val job = JobConfig().withSync(JobSyncConfig()).withRefresh(RefreshConfig())
      val selection = catalogue.jobSelection(source, version, image, true)
      job.sync.setAdditionalProperty(CredentialProfileCatalogue.JOB_SELECTION, selection)
      job.refresh.setAdditionalProperty(CredentialProfileCatalogue.JOB_SELECTION, selection)

      val stored = Jsons.deserialize(Jsons.serialize(job), JobConfig::class.java)
      for (properties in listOf(stored.sync.additionalProperties, stored.refresh.additionalProperties)) {
        // The connection owner compares every key, so a value that does not apply must stay an explicit null.
        val kept = Jsons.jsonNode(properties[CredentialProfileCatalogue.JOB_SELECTION])
        for (key in listOf("runtimeImage", "runtimeReleaseId", "runtimeVersion", "manifestSha256", "authenticators")) {
          assertEquals(definition == POSTGRES, checkNotNull(kept.get(key)) { "$key was dropped" }.isNull, key)
        }
        assertEquals(
          selection,
          catalogue.verifyJobSelection(properties[CredentialProfileCatalogue.JOB_SELECTION], source, version, image, true),
        )
      }
    }
  }

  @Test
  fun `queued job refuses a changed secret coordinate without an actor write`() {
    val ref =
      io.airbyte.config.secrets.SecretReferenceConfig(
        io.airbyte.config.secrets.SecretCoordinate
          .ExternalSecretCoordinate("reference-v1"),
      )
    val refs = io.mockk.mockk<io.airbyte.domain.services.secrets.SecretReferenceService>()
    var current = ref
    io.mockk.every { refs.getConfigWithSecretReferences(any(), any(), any()) } answers {
      io.airbyte.config.secrets
        .ConfigWithSecretReferences(secondArg(), mapOf("$.otherSecret" to current))
    }
    val withRefs =
      CredentialProfileCatalogue(
        ENABLED,
        io.airbyte.data.services
          .ManagedRuntimeInventory(ENABLED, io.mockk.mockk(relaxed = true)),
        refs,
      )
    val source =
      SourceConnection()
        .withSourceId(UUID.randomUUID())
        .withWorkspaceId(UUID.randomUUID())
        .withSourceDefinitionId(GMAIL)
        .withConfiguration(using("gmail.oauth"))
    source.setAdditionalProperty("configurationRevision", UUID.randomUUID().toString())
    val version = credentialVersion(GMAIL)
    val selection = checkNotNull(withRefs.jobSelection(source, version, "airbyte/source-gmail:1", true))
    current =
      ref.copy(
        secretCoordinate =
          io.airbyte.config.secrets.SecretCoordinate
            .ExternalSecretCoordinate("reference-v2"),
      )
    assertThrows<CredentialBindingRejectedException> {
      withRefs.verifyJobSelection(selection, source, version, "airbyte/source-gmail:1", true)
    }
    assertThrows<CredentialBindingRejectedException> { withRefs.inlinedConfiguration(source, selection) }
  }

  @Test
  fun `profile mapping cannot be changed under an existing connector approval`() {
    val original = checkNotNull(CredentialProfileCatalogue::class.java.getResource(CredentialProfileCatalogue.BUNDLED_CATALOGUE)).readText()
    val changed =
      java.nio.file.Files
        .createTempFile("credential-profile", ".yaml")
    try {
      java.nio.file.Files
        .writeString(changed, original.replace("gmail.readonly", "gmail.modify"))
      val changedCatalogue = catalogue(ENABLED.copy(profilesFile = changed.toString()))
      assertEquals(false, changedCatalogue.supportsProfile(GMAIL, "gmail.oauth"))
      val source =
        SourceConnection()
          .withSourceId(UUID.randomUUID())
          .withWorkspaceId(UUID.randomUUID())
          .withSourceDefinitionId(GMAIL)
          .withConfiguration(using("gmail.oauth"))
      assertThrows<CredentialBindingRejectedException> {
        changedCatalogue.jobSelection(source, credentialVersion(GMAIL), "airbyte/source-gmail:1")
      }
    } finally {
      java.nio.file.Files
        .deleteIfExists(changed)
    }
  }

  @Test
  fun `material jobs need no shared runtime`() {
    val source =
      SourceConnection()
        .withSourceId(UUID.randomUUID())
        .withWorkspaceId(UUID.randomUUID())
        .withSourceDefinitionId(catalogue.find("postgres.login")!!.sourceDefinitionId)
        .withConfiguration(using("postgres.login"))
    val version = credentialVersion(POSTGRES)
    val image = "airbyte/source-postgres:3"
    val withoutRuntime = catalogue
    val selection = withoutRuntime.jobSelection(source, version, image)
    assertEquals(3, selection?.path("version")?.asInt())
    assertNull(withoutRuntime.verifyJobSelection(selection, source, version, image)?.path("runtimeImage")?.textValue())
  }

  @Test
  fun `inventory rejects invalid and ambiguous executable approvals`() {
    val parse = io.airbyte.data.services.ManagedRuntimeInventory.Companion::parse
    assertEquals(1, parse(ENABLED.runtimeInventory).releases.size)
    listOf(
      ENABLED.runtimeInventory.replace("7.53.0", "8.53.0"),
      ENABLED.runtimeInventory.replace("registry.example/runtime", "example/runtime"),
      ENABLED.runtimeInventory.replace("OAuthAuthenticator", "CustomAuthenticator"),
      ENABLED.runtimeInventory.replace("airbyte/source-gmail:1", "airbyte/source-gmail:latest"),
      """{"releases":[],"releases":[]}""",
    ).forEach { invalid -> assertThrows<Exception> { parse(invalid) } }
  }

  @Test
  fun `mistakes in a catalogue are refused`() {
    assertEquals(1, CredentialProfileCatalogue.parse(valid).size)
    listOf(
      "$valid\n$valid",
      valid.replace("/api_key", "api_key"),
      "$valid\n  image: example/image:1",
      "$valid\n  unknown: true",
      valid.replace("example.key", "Example Key"),
      valid.replace("/api_key: value", "{}"),
    ).forEach { assertThrows<Exception>(it) { CredentialProfileCatalogue.parse(it) } }
  }

  private fun using(profileId: String) =
    if (profileId == "gmail.oauth") {
      json(
        """{"credentials":{"auth_type":"Client","client_id":{"_secret":"account:$BINDING/$profileId#value"},"client_secret":{"_secret":"account:$BINDING/$profileId#value"},"client_refresh_token":{"_secret":"account:$BINDING/$profileId#value"}}}""",
      )
    } else {
      json("""{"username":{"_secret":"account:$BINDING/$profileId#username"},"password":{"_secret":"account:$BINDING/$profileId#password"}}""")
    }
}
