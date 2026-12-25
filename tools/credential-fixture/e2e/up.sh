#!/usr/bin/env bash
# Starts an isolated Airbyte in its own kind cluster, with the fixture as its account service.
#
# Usage: up.sh <work-dir> [fixture|images|install]
# With no part it does all three in order. Repeat a part to apply a change to it.
# The work directory receives the cluster's kubeconfig and throwaway certificates. The user's own
# kubeconfig is never touched. Remove everything with:
#   kind delete cluster --name cherragon-credentials-e2e --kubeconfig <work-dir>/kubeconfig
#
# Needs docker, kind, kubectl and openssl, and service images tagged `credentials-e2e`.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../.." && pwd)
work=$(mkdir -p "$1" && cd "$1" && pwd)
part=${2:-all}
arch=$(docker version --format "{{.Server.Arch}}")
cluster=cherragon-credentials-e2e
node_image=kindest/node:v1.32.2@sha256:f226345927d7e348497136874b6d207e0b32cc52154ad8323129352923a3142f
gmail_image=cherragon/source-gmail:managed-local
google_names=(gmail.googleapis.com oauth2.googleapis.com accounts.google.com)
gmail_base=${GMAIL_BASE_IMAGE:-$gmail_image} # built by bin/build_managed_connector.py in the Python CDK
export KUBECONFIG=$work/kubeconfig

# Certificates for the fixture, and for the names of the Google services it stands in for.
if [ ! -f "$work/ca.pem" ]; then
  openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj "/CN=credential fixture CA" \
    -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign" \
    -keyout "$work/ca.key" -out "$work/ca.pem" 2>/dev/null
fi
openssl req -newkey rsa:2048 -nodes -subj "/CN=credential-fixture" -keyout "$work/tls.key" -out "$work/tls.csr" 2>/dev/null
{ printf 'subjectAltName=DNS:credential-fixture.fixture.svc.cluster.local' && printf ',DNS:%s' "${google_names[@]}" && printf '\nauthorityKeyIdentifier=keyid\n'; } >"$work/san.cnf"
openssl x509 -req -days 30 -in "$work/tls.csr" -CA "$work/ca.pem" -CAkey "$work/ca.key" -CAcreateserial \
  -extfile "$work/san.cnf" -out "$work/tls.crt" 2>/dev/null

kind get clusters 2>/dev/null | grep -qx "$cluster" ||
  kind create cluster --name "$cluster" --image "$node_image" --kubeconfig "$KUBECONFIG" --wait 120s

load() {
  printf '%s\n' "$@" | xargs -P 3 -I{} sh -c \
    'docker save "{}" | docker exec -i '"$cluster"'-control-plane ctr --namespace=k8s.io images import --platform linux/'"$arch"' - >/dev/null && echo "loaded {}"'
}

fixture() {
  # The connector under test is unchanged, except that it trusts the fake Gmail's certificate.
  mkdir -p "$work/gmail"
  cp "$work/ca.pem" "$work/gmail/ca.pem"
  printf 'FROM %s\nUSER root\nCOPY ca.pem /tmp/ca.pem\nRUN cat /tmp/ca.pem >> "$(python -m certifi)"\nUSER airbyte\n' "$gmail_base" >"$work/gmail/Dockerfile"
  docker build -q -t cherragon/source-gmail:e2e-trust "$work/gmail"
  load python:3.13-slim postgres:13-alpine cherragon/source-gmail:e2e-trust
  docker exec "$cluster-control-plane" ctr --namespace=k8s.io images tag --force \
    docker.io/cherragon/source-gmail:e2e-trust "docker.io/$gmail_image" >/dev/null

  for namespace in fixture airbyte; do
    kubectl create namespace "$namespace" --dry-run=client -o yaml | kubectl apply -f -
  done
  kubectl -n fixture create configmap credential-fixture --from-file=fixture.py="$here/../fixture.py" \
    --from-file=bindings.json="$here/../bindings.example.json" --dry-run=client -o yaml | kubectl apply -f -
  kubectl -n fixture create secret tls credential-fixture-tls --cert="$work/tls.crt" --key="$work/tls.key" --dry-run=client -o yaml | kubectl apply -f -
  kubectl -n airbyte create configmap credential-authority-ca --from-file=ca.pem="$work/ca.pem" --dry-run=client -o yaml | kubectl apply -f -
  kubectl apply -f "$here/fixture.yaml"

  # Inside this cluster only, Google's names lead to the fixture.
  kubectl -n kube-system get configmap coredns -o yaml |
    awk -v to=credential-fixture.fixture.svc.cluster.local -v names="${google_names[*]}" '
      /rewrite name/ { next }
      { print }
      /^ *ready$/ { sub(/ready/, ""); n = split(names, name, " "); for (i = 1; i <= n; i++) print $0 "rewrite name " name[i] " " to }' |
    kubectl apply -f -
  kubectl -n kube-system rollout restart deployment coredns
  kubectl -n fixture rollout status deployment --timeout=180s
}

images() {
  local services=(server worker workload-api-server workload-launcher cron bootloader container-orchestrator connector-sidecar workload-init-container db)
  services=("${services[@]/#/airbyte/}")
  load "${services[@]/%/:credentials-e2e}" airbyte/source-postgres:3.8.11 airbyte/destination-postgres:3.0.24 \
    temporalio/server:1.30.8 temporalio/admin-tools:1.30.8 airbyte/minio:RELEASE.2023-11-20T22-40-07Z
}

install_airbyte() {
  kind get kubeconfig --name "$cluster" --internal >"$work/kubeconfig-internal"
  docker run --rm --network kind -v "$repo/charts/v2/airbyte:/chart:ro" -v "$here/values.yaml:/values.yaml:ro" \
    -v "$work/kubeconfig-internal:/kubeconfig:ro" -e KUBECONFIG=/kubeconfig alpine/helm:3.19.0 \
    upgrade --install airbyte /chart --namespace airbyte --values /values.yaml --timeout 15m --wait
  kubectl -n airbyte get pods
}

case $part in
  fixture | images) "$part" ;;
  install) install_airbyte ;;
  all)
    fixture
    images
    install_airbyte
    ;;
  *) echo "unknown part: $part" >&2 && exit 2 ;;
esac
