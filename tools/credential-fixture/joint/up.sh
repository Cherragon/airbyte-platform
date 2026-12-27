#!/usr/bin/env bash
# Isolated Airbyte for the joint proof with a real Contexts and Account. docs/cherragon/joint-proof.md explains the order.
#
# Usage: up.sh <work-dir> measure|cluster|images|install|versions|proxy|settings|down
#
# It uses only its own kind cluster, kubeconfig, proxy container and names. It never touches another cluster.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../.." && pwd)
work=$(mkdir -p "$1" && cd "$1" && pwd)
part=${2:?name a part}
cluster=${JOINT_CLUSTER:-cherragon-abf11-joint}
node=$cluster-control-plane
proxy=$cluster-proxy
network=${JOINT_NETWORK:-cherragon} # where Contexts and Account's private listener are
api_host=${JOINT_API_HOST:-airbyte-joint}
workload_host=${JOINT_WORKLOAD_HOST:-airbyte-joint-workload}
kind=${KIND:-kind}
node_image=kindest/node:v1.32.2@sha256:f226345927d7e348497136874b6d207e0b32cc52154ad8323129352923a3142f
export KUBECONFIG=$work/kubeconfig
umask 077
[ "$cluster" != airbyte-abctl ] || { echo "That cluster belongs to the owner." >&2 && exit 2; }

arch() { docker version --format '{{.Server.Arch}}'; }

# The digest that containerd gives an image loaded with `docker save`. It is not the image ID.
manifest_digest() {
  docker save "$1" | python3 -I -c '
import json, sys, tarfile
for member in (archive := tarfile.open(fileobj=sys.stdin.buffer, mode="r|")):
    if member.name == "index.json":
        print(json.load(archive.extractfile(member))["manifests"][0]["digest"])'
}

load() {
  printf '%s\n' "$@" | xargs -P 3 -I{} sh -c \
    'docker save "$1" | docker exec -i "$2" ctr --namespace=k8s.io images import --platform "linux/$3" - >/dev/null && echo "loaded $1"' \
    load {} "$node" "$(arch)"
}

# Pins the shared runtime. RUNTIME_IMAGE is the local tag of the approved build; the other two are what was announced for it.
measure() {
  : "${RUNTIME_IMAGE:?the shared runtime image}" "${RUNTIME_VERSION:?its CDK version}" "${RUNTIME_DIGEST:?its manifest digest}"
  local version digest
  version=$(docker run --rm --network none --entrypoint python "$RUNTIME_IMAGE" -c 'from importlib.metadata import version; print(version("airbyte-cdk").split("+")[0])')
  digest=$(manifest_digest "$RUNTIME_IMAGE")
  [ "$version" = "$RUNTIME_VERSION" ] || { echo "The runtime has CDK $version, not $RUNTIME_VERSION." >&2 && exit 1; }
  [ "$digest" = "$RUNTIME_DIGEST" ] || { echo "The runtime's manifest digest is $digest, not $RUNTIME_DIGEST." >&2 && exit 1; }
  echo "docker.io/cherragon/source-declarative-manifest:$version@$digest" >"$work/runtime-image"
  cat "$work/runtime-image"
}

cluster() {
  "$kind" get clusters 2>/dev/null | grep -qx "$cluster" ||
    "$kind" create cluster --name "$cluster" --image "$node_image" --kubeconfig "$KUBECONFIG" --wait 120s
  docker network inspect "$network" --format '{{range .Containers}}{{println .Name}}{{end}}' | grep -qx "$node" ||
    docker network connect "$network" "$node"
}

images() {
  : "${PLATFORM_TAG:?the tag of the platform images, such as abf11-<sha>}"
  local pinned services=(server worker workload-api-server workload-launcher cron bootloader container-orchestrator connector-sidecar workload-init-container db)
  services=("${services[@]/#/airbyte/}")
  load "${services[@]/%/:$PLATFORM_TAG}" "${RUNTIME_IMAGE:?}" airbyte/destination-postgres:3.0.24 \
    temporalio/server:1.30.8 temporalio/admin-tools:1.30.8 airbyte/minio:RELEASE.2023-11-20T22-40-07Z
  # Kubernetes looks up a name with a digest without its tag. Connector images are pulled by their published digest.
  pinned=$(cat "$work/runtime-image")
  docker exec "$node" ctr --namespace=k8s.io images tag --force "docker.io/$RUNTIME_IMAGE" "${pinned%%:*}@${pinned##*@}" >/dev/null
  docker exec "$node" crictl inspecti -q "${pinned%%:*}@${pinned##*@}" >/dev/null
}

install_airbyte() {
  : "${PLATFORM_TAG:?}" "${ADMISSION_URL:?Contexts admission URL}" "${ACCOUNT_URL:?origin of Account private listener}"
  : "${ADMISSION_CA:?CA file for Contexts}" "${ACCOUNT_CA:?CA file for Account}"
  # Contexts knows the token by the SHA-256 of these 64 characters, so it is made once and kept.
  [ -f "$work/admission-token" ] || openssl rand -hex 32 | tr -d '\n' >"$work/admission-token"
  [ -f "$work/inventory.json" ] || PROFILES_FILE="$here/profiles.yaml" python3 "$here/../e2e/inventory.py" "$work" --runtime-only >/dev/null
  python3 - "$work" "$PLATFORM_TAG" "$ADMISSION_URL" "$ACCOUNT_URL" "https://$api_host" <<'PYDATA'
import json, pathlib, sys
work, tag, admission, account, airbyte = pathlib.Path(sys.argv[1]), *sys.argv[2:]
inventory = json.loads((work / "inventory.json").read_text())
images = {f"{item['repository']}:{item['version']}@{item['digest']}" for item in inventory["releases"]}
if (work / "runtime-image").read_text().strip() not in images:
    raise SystemExit("The measured runtime is not in the approved inventory.")
# Each service gets only what it needs. global.env_vars would give all of it to every service, in a ConfigMap.
approvals = {"RUNTIME_INVENTORY": json.dumps(inventory)}
shared = approvals | {
    "ENABLED": "true",
    "CONTROL_URL": admission,
    "DATA_URL": account,
    "PROFILES_FILE": "/etc/credential-authority/profiles.yaml",
}
jobs = shared | {
    "CONTROL_CA_FILE": "/etc/credential-authority/control-ca.pem",
    "CA_FILE": "/etc/credential-authority/data-ca.pem",
}


def env(settings, token):
    return [{"name": f"CREDENTIAL_AUTHORITY_{name}", "value": value} for name, value in settings.items()] + token


secret = {"secretKeyRef": {"name": "credential-authority-token", "key": "token"}}
(work / "joint-values.json").write_text(json.dumps({
    "global": {"airbyteUrl": airbyte, "image": {"tag": tag}},
    "airbyteBootloader": {"extraEnv": env(approvals, [])},
    # The server refuses to start without a token. It would send it only for jobs of an external data plane, which reach
    # the workload API through the server. There are none here, so it does not get the real one.
    "server": {"extraEnv": env(shared, [{"name": "CREDENTIAL_AUTHORITY_CONTROL_TOKEN", "value": "not-the-real-token"}])},
    "workloadApiServer": {"extraEnv": env(jobs, [{"name": "CREDENTIAL_AUTHORITY_CONTROL_TOKEN", "valueFrom": secret}])},
}))
PYDATA
  kubectl create namespace airbyte --dry-run=client -o yaml | kubectl apply -f -
  kubectl -n airbyte create configmap credential-authority --from-file=control-ca.pem="$ADMISSION_CA" \
    --from-file=data-ca.pem="$ACCOUNT_CA" --from-file=profiles.yaml="$here/profiles.yaml" --dry-run=client -o yaml | kubectl apply -f -
  kubectl -n airbyte create secret generic credential-authority-token --from-file=token="$work/admission-token" --dry-run=client -o yaml | kubectl apply -f -
  # On this network the listener's name may belong to another container, so the cluster gets the right address for it.
  if [ -n "${ACCOUNT_IP:-}" ]; then
    local account_host
    account_host=$(python3 -c 'import sys, urllib.parse; print(urllib.parse.urlsplit(sys.argv[1]).hostname)' "$ACCOUNT_URL")
    kubectl -n kube-system get configmap coredns -o yaml |
      awk -v entry="$ACCOUNT_IP $account_host" '
        /^ *hosts \{$/ { skip = 1 }
        !skip { print }
        skip && /^ *\}$/ { skip = 0 }
        /^ *ready$/ { indent = $0; sub(/ready/, "", indent); print indent "hosts {"; print indent "  " entry; print indent "  fallthrough"; print indent "}" }' |
      kubectl apply -f -
    kubectl -n kube-system rollout restart deployment coredns
    kubectl -n kube-system rollout status deployment coredns --timeout=120s
  fi
  "$kind" get kubeconfig --name "$cluster" --internal >"$work/kubeconfig-internal"
  docker run --rm --network kind -v "$repo/charts/v2/airbyte:/chart:ro" -v "$here/values.yaml:/values.yaml:ro" \
    -v "$work/joint-values.json:/joint-values.json:ro" -v "$work/kubeconfig-internal:/kubeconfig:ro" -e KUBECONFIG=/kubeconfig alpine/helm:3.19.0 \
    upgrade --install airbyte /chart --namespace airbyte --values /values.yaml --values /joint-values.json --timeout 15m --wait
  for service in "airbyte-airbyte-server-svc 30001" "airbyte-workload-api-server-svc 30002"; do
    set -- $service
    kubectl -n airbyte patch service "$1" --type=json \
      -p "[{\"op\":\"replace\",\"path\":\"/spec/type\",\"value\":\"NodePort\"},{\"op\":\"add\",\"path\":\"/spec/ports/0/nodePort\",\"value\":$2}]"
  done
  kubectl -n airbyte get pods
}

# Selects the approved connector releases. An install puts a connector that no source uses yet back on Airbyte's default.
versions() {
  python3 - "$KUBECONFIG" <<'PYDATA'
import base64, json, subprocess, sys, urllib.request
RELEASES = {
    "decd338e-5647-4c0b-adf4-da0e75f5a750": "3.8.11",  # postgres
    "f7833dac-fc18-4feb-a2a9-94b22001edc6": "0.0.52",  # gmail
    "bfd1ddf8-ae8a-4620-b1d7-55597d2ba08c": "1.0.6",  # bigquery
    "7cf88806-25f5-4e1a-b422-b2fa9e1b0090": "0.1.5",  # elasticsearch
}
kubectl = ["kubectl", "--kubeconfig", sys.argv[1], "-n", "airbyte"]
secret = json.loads(subprocess.run([*kubectl, "get", "secret", "airbyte-auth-secrets", "-o", "json"], capture_output=True, check=True).stdout)["data"]
login = {name: base64.b64decode(secret[f"instance-admin-{key}"]).decode() for name, key in (("client_id", "client-id"), ("client_secret", "client-secret"))}
forward = subprocess.Popen([*kubectl, "port-forward", "svc/airbyte-airbyte-server-svc", ":8001"], stdout=subprocess.PIPE, text=True)
try:
    address = "http://" + forward.stdout.readline().removeprefix("Forwarding from ").split(" ")[0]

    def call(path, body, token=None):
        headers = {"Content-Type": "application/json"} | ({"Authorization": f"Bearer {token}"} if token else {})
        with urllib.request.urlopen(urllib.request.Request(f"{address}/api/v1/{path}", json.dumps(body).encode(), headers), timeout=300) as response:
            return json.loads(response.read() or b"{}")

    token = call("applications/token", login)["access_token"]
    workspace = call("workspaces/list_by_organization_id", {"organizationId": "00000000-0000-0000-0000-000000000000"}, token)["workspaces"][0]["workspaceId"]
    for definition, tag in RELEASES.items():
        token = call("applications/token", login)["access_token"]  # tokens last minutes
        found = call("source_definitions/update", {"sourceDefinitionId": definition, "workspaceId": workspace, "dockerImageTag": tag}, token)
        print(found["dockerRepository"], found["dockerImageTag"])
finally:
    forward.terminate()
PYDATA
}

# HTTPS names through which Contexts reaches this Airbyte. PROXY_CERT covers both names and chains to a CA that Contexts trusts.
start_proxy() {
  : "${PROXY_CERT:?certificate for $api_host and $workload_host}" "${PROXY_KEY:?its key}"
  sed -e "s/__API_HOST__/$api_host/" -e "s/__WORKLOAD_HOST__/$workload_host/" -e "s/__NODE__/$node/" "$here/proxy.conf" >"$work/proxy.conf"
  chmod 644 "$work/proxy.conf"
  docker rm -f "$proxy" >/dev/null 2>&1 || true
  docker run -d --name "$proxy" --network "$network" --network-alias "$api_host" --network-alias "$workload_host" \
    -v "$work/proxy.conf:/etc/nginx/conf.d/default.conf:ro" -v "$PROXY_CERT:/tls/tls.crt:ro" -v "$PROXY_KEY:/tls/tls.key:ro" \
    --entrypoint nginx "${PROXY_IMAGE:-cherragon-gateway:dev}" -g 'daemon off;'
}

# What Contexts must be started with. It prints where a secret is, never the secret.
settings() {
  local db=(kubectl -n airbyte exec airbyte-db-0 -- psql -U airbyte -d db-airbyte -Atc)
  secret() { kubectl -n airbyte get secret airbyte-auth-secrets -o "jsonpath={.data.$1}" | base64 -d; }
  # Looked up before anything is printed, so that a missing one stops here and is never printed as empty.
  local client workspace dataplane
  client=$(secret dataplane-client-id)
  workspace=$("${db[@]}" "SELECT id FROM workspace WHERE NOT tombstone ORDER BY created_at LIMIT 1")
  # The launcher signs in as the service account of its data plane, whose ID is the client ID.
  dataplane=$("${db[@]}" "SELECT id FROM dataplane WHERE NOT tombstone AND service_account_id::text = '${client:?The secret has no data plane client ID.}'")
  : "${workspace:?This Airbyte has no workspace.}" "${dataplane:?No data plane belongs to the client ID in the secret.}"
  cat <<TEXT
CONTEXT__CONNECTORS__AIRBYTE_API_BASE_URL=https://$api_host/api/public
CONTEXT__CONNECTORS__AIRBYTE_WORKSPACE_ID=$workspace
CONTEXT__CONNECTORS__AIRBYTE_CLIENT_ID=$(secret instance-admin-client-id)
CONTEXT__CONNECTORS__AIRBYTE_WORKLOAD_ADMISSION__WORKLOAD_API_ORIGIN=https://$workload_host
CONTEXT__CONNECTORS__AIRBYTE_WORKLOAD_ADMISSION__DATAPLANE_ID=$dataplane
CONTEXT__CONNECTORS__AIRBYTE_WORKLOAD_ADMISSION__PLATFORM_TOKEN_SHA256=$(openssl dgst -sha256 -r "$work/admission-token" | cut -d' ' -f1)
# CONTEXT__CONNECTORS__AIRBYTE_CLIENT_SECRET: key instance-admin-client-secret of secret airbyte/airbyte-auth-secrets
TEXT
}

down() {
  docker rm -f "$proxy" >/dev/null 2>&1 || true
  "$kind" delete cluster --name "$cluster" --kubeconfig "$KUBECONFIG"
}

case $part in
  measure | cluster | images | versions | settings | down) "$part" ;;
  install) install_airbyte ;;
  proxy) start_proxy ;;
  *) echo "unknown part: $part" >&2 && exit 2 ;;
esac
