# Credential fixture

`fixture.py` is a stand-in for the account service, and for the parts of Gmail that the Gmail
connector uses. It holds made-up accounts (`bindings.example.json`), hands out short-lived access and
records each call, so tests can check what Airbyte did. It is for local use only.

```bash
python3 tools/credential-fixture/test_fixture.py
```

## Proving it through Airbyte

`e2e/` runs a separate Airbyte in its own kind cluster, with the fixture as its account service.

1. Build the service images and tag each one `airbyte/<service>:credentials-e2e`
   (`./gradlew :oss:airbyte-<service>:dockerCopyDistribution`, then
   `docker build -f airbyte-<service>/Dockerfile airbyte-<service>/build/airbyte/docker`).
2. Build the shared runtime from the Python CDK's `Dockerfile` and tag it
   `cherragon/source-declarative-manifest:managed-local-3`, or name another tag in `RUNTIME_IMAGE`.
   Connectors keep their published images. A source that renews tokens runs its own manifest on this one.
3. Start it, then run the scenarios:

```bash
tools/credential-fixture/e2e/up.sh <work-dir>
```

```bash
python3 tools/credential-fixture/e2e/prove.py <work-dir>
```

`up.sh` describes how to remove everything again.
