.PHONY: compile test lint format

MODULE ?= :oss:airbyte-domain:services
TEST ?= *Credential*Test

compile:
	./gradlew $(MODULE):compileKotlin

test:
	./gradlew $(MODULE):test --tests '$(TEST)'

lint:
	./gradlew $(MODULE):spotlessCheck checkTestFrameworkImports

format:
	./gradlew $(MODULE):spotlessApply
