#!/usr/bin/env python3
"""Measures exact releases for operator review.

Usage: inventory.py <work-dir> [--runtime-only | --approve-fixture]

Reads the runtime pin, persisted connector specifications and original manifests. Writes
<work-dir>/candidate-inventory.json unless the operator explicitly selects --approve-fixture.
--runtime-only contains no connector approvals and can bootstrap the isolated fixture.
The first install has no specifications to read yet, so --runtime-only approves just the runtime.

PROFILES_FILE names another profiles file than the bundled one. RUNTIME_IMAGE is the runtime in the local Docker, unless
it is the one that e2e/up.sh builds: a tag, or <repository>@<digest> after pulling a published one. Either is used only
if its digest is the one in <work-dir>/runtime-image. AIRBYTE_NAMESPACE is where Airbyte runs, if not in "airbyte".

Needs docker, kubectl and PyYAML.
"""

import argparse
import hashlib
import json
import os
import re
import subprocess
import tarfile
from pathlib import Path

import yaml

PARSER = argparse.ArgumentParser(description=__doc__)
PARSER.add_argument("work_dir", type=Path)
MODE = PARSER.add_mutually_exclusive_group()
MODE.add_argument("--runtime-only", action="store_true")
MODE.add_argument("--approve-fixture", action="store_true")
ARGS = PARSER.parse_args()
WORK = ARGS.work_dir.resolve()
BUNDLED = Path(__file__).parents[3] / "airbyte-domain/services/src/main/resources/credential-profiles.yaml"
PROFILES = Path(os.environ.get("PROFILES_FILE") or BUNDLED)
NAMESPACE = os.environ.get("AIRBYTE_NAMESPACE") or "airbyte"
RUNTIMES = [os.environ.get("RUNTIME_IMAGE"), "cherragon/source-declarative-manifest:e2e-trust"]
# Each profile that the proof uses, with the release that it is approved for.
CONNECTORS = {
    "postgres.login": "airbyte/source-postgres:3.8.11",
    "gmail.token.top-level": "airbyte/source-gmail:0.0.52",
    # Only in the profiles of the joint proof.
    "bigquery.service-account": "airbyte/source-bigquery:1.0.6",
    "elasticsearch.authentication": "airbyte/source-elasticsearch:0.1.5",
}
MANIFEST = "/airbyte/integration_code/source_declarative_manifest/manifest.yaml"
# The defaults of the server's CredentialProfile, because the digest covers every field.
PROFILE_DEFAULTS = {
    "requiredScopes": [], "resetFields": [], "constantFields": {}, "detailFields": {}, "allowedValues": {}, "materialFieldTypes": {}, "expectedMaterialFields": {},
}
# Runs on the runtime itself, so it sees the manifest as the runtime will.
FIND_AUTHENTICATORS = """
import json, sys, yaml
from airbyte_cdk.sources.declarative.parsers.manifest_component_transformer import ManifestComponentTransformer
from airbyte_cdk.sources.declarative.parsers.manifest_reference_resolver import ManifestReferenceResolver
manifest = ManifestReferenceResolver().preprocess_manifest(yaml.safe_load(sys.stdin))
manifest = ManifestComponentTransformer().propagate_types_and_parameters("", manifest, {})
found = {}
def walk(node, path, parent):
    if isinstance(node, list):
        node = dict(enumerate(node))
    elif isinstance(node, dict):
        if parent == "HttpRequester" and path.endswith("/authenticator"):
            found[path] = node["type"]
        parent = node.get("type")
    else:
        return
    for key, child in node.items():
        if key not in ("$parameters", "definitions"):
            walk(child, path + "/" + str(key).replace("~", "~0").replace("/", "~1"), parent)
walk(manifest["streams"], "/streams", None)
print(json.dumps(found))
"""


def run(*command, text=None):
    return subprocess.run(command, input=text, capture_output=True, check=True, timeout=120).stdout


def digest(value):
    text = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(text.encode()).hexdigest()


def manifest_digest(image):
    """The digest that containerd gives the image, or None if there is no such image. It is not the image ID."""
    found = None
    with subprocess.Popen(["docker", "save", image], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as saved:
        try:
            for member in (archive := tarfile.open(fileobj=saved.stdout, mode="r|")):
                if member.name == "index.json":
                    found = json.load(archive.extractfile(member))["manifests"][0]["digest"]
        except tarfile.ReadError:
            return None
    return found


def registry_digests(image):
    """The digests under which Docker pulled the image. `docker save` does not keep them."""
    found = subprocess.run(["docker", "image", "inspect", image, "--format", "{{json .RepoDigests}}"], capture_output=True)
    return [name.partition("@")[2] for name in json.loads(found.stdout.strip() or "[]")]


def local_runtime(sha):
    for image in filter(None, RUNTIMES):
        if sha in registry_digests(image) or manifest_digest(image) == sha:
            return image
    raise SystemExit(f"No local image is the pinned runtime {sha}. Set RUNTIME_IMAGE to its tag.")


def spec_of(image):
    repository, tag = image.split(":")
    query = f"SELECT spec FROM actor_definition_version WHERE docker_repository = '{repository}' AND docker_image_tag = '{tag}'"
    kubectl = ["kubectl", "--kubeconfig", str(WORK / "kubeconfig"), "-n", NAMESPACE, "exec", "airbyte-db-0", "--"]
    rows = run(*kubectl, "psql", "-U", "airbyte", "-d", "db-airbyte", "-Atc", query).decode().splitlines()
    if len(rows) != 1:
        raise SystemExit(f"Airbyte has {len(rows)} versions for {image}. Run `prove.py <work-dir> versions` first.")
    return json.loads(rows[0])


def connector(profile, runtime_id, runtime_image):
    image = CONNECTORS[profile["id"]]
    run("docker", "pull", "-q", image)
    pinned = json.loads(run("docker", "image", "inspect", image, "--format", "{{json .RepoDigests}}"))
    approval = {
        "definitionId": profile["sourceDefinitionId"],
        "sourceImage": image,
        "sourceDigest": pinned[0].split("@")[1],
        "specSha256": digest(spec_of(image)),
        "profileId": profile["id"],
        "profileSha256": digest(PROFILE_DEFAULTS | profile),
    }
    if profile["mode"] == "RENEWABLE_TOKEN":
        manifest = run("docker", "run", "--rm", "--network", "none", "--entrypoint", "cat", image, MANIFEST)
        command = ["docker", "run", "--rm", "-i", "--network", "none", "--entrypoint", "python", runtime_image, "-c", FIND_AUTHENTICATORS]
        approval |= {
            "runtimeReleaseId": runtime_id,
            "manifestSha256": hashlib.sha256(manifest).hexdigest(),
            "authenticators": json.loads(run(*command, text=manifest)),
        }
    # An ID may never stand for something else, so it follows from what it approves.
    return {"approvalId": f"{profile['id']}-{digest(approval)[:12]}"} | approval


def main():
    pinned = (WORK / "runtime-image").read_text().strip()
    repository, version, sha = re.fullmatch(r"(.+):([\d.]+)@(sha256:[0-9a-f]{64})", pinned).groups()
    release = {"releaseId": f"cdk-{version}-{sha[7:19]}", "major": int(version.split(".")[0]), "version": version, "repository": repository, "digest": sha}
    approved = ARGS.runtime_only or ARGS.approve_fixture
    inventory = {"schemaVersion": 1, "status": "approved" if approved else "candidate", "releases": [release], "connectors": []}
    if not ARGS.runtime_only:
        profiles = [p for p in yaml.safe_load(PROFILES.read_text()) if p["id"] in CONNECTORS]
        runtime = local_runtime(sha)
        inventory["connectors"] = [connector(p, release["releaseId"], runtime) for p in profiles]
    name = "inventory.json" if approved else "candidate-inventory.json"
    (WORK / name).write_text(json.dumps(inventory, indent=2, sort_keys=True) + "\n")
    print(json.dumps(inventory, indent=2))


main()
