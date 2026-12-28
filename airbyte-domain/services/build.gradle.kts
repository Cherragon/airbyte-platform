plugins {
  id("io.airbyte.gradle.jvm.lib")
}

dependencies {
  ksp(platform(libs.micronaut.platform))
  ksp(libs.bundles.micronaut.annotation.processor)
  ksp(libs.micronaut.openapi)

  implementation(libs.bundles.micronaut.annotation)
  implementation(libs.bundles.jackson)
  implementation(libs.jooq)
  implementation(libs.grpc.netty.shaded)
  implementation(libs.grpc.protobuf)
  implementation(libs.grpc.stub)
  implementation(libs.micronaut.cache.caffeine)
  implementation(libs.bundles.micronaut.data.jdbc)
  implementation(project(":oss:airbyte-config:config-models"))
  implementation(project(":oss:airbyte-config:config-persistence"))
  implementation(project(":oss:airbyte-config:config-secrets"))
  implementation(project(":oss:airbyte-commons"))
  implementation(project(":oss:airbyte-commons-entitlements"))
  implementation(project(":oss:airbyte-commons-micronaut"))
  implementation(project(":oss:airbyte-data"))
  implementation(project(":oss:airbyte-db:jooq"))
  implementation(project(":oss:airbyte-domain:models"))
  implementation(project(":oss:airbyte-featureflag"))
  implementation(project(":oss:airbyte-api:problems-api")) // TODO remove this once api-problems are refactored into domain-problems
  implementation(libs.openai.java)
  implementation(libs.otel.annotations)

  testImplementation(libs.mockk)
  testImplementation(libs.assertj.core)
}

tasks.register<JavaExec>("validateCredentialCandidate") {
  group = "verification"
  description = "Validate one CDK qualification candidate against the Platform artifact contract"
  classpath = sourceSets.main.get().runtimeClasspath
  mainClass.set("io.airbyte.domain.services.credentials.CredentialQualificationCandidate")
  providers.gradleProperty("credentialCandidateFile").orNull?.let { args(it) }
  providers.gradleProperty("credentialRuntimeInventory").orNull?.let { args(it) }
}


tasks.register<JavaExec>("digestLegacyManagedSource") {
  group = "verification"
  description = "Hash an authoritative reference-only export for managed source cutover"
  classpath = sourceSets.main.get().runtimeClasspath
  mainClass.set("io.airbyte.domain.services.credentials.LegacyManagedSourceAdoptions")
  providers.gradleProperty("legacySourceExport").orNull?.let { args(it) }
}
