#!/usr/bin/env bash
set -euo pipefail

here="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
chart="${AIRBYTE_CHART:-$here/../../../charts/v2/airbyte}"
command="${1:-}"
if [ "$#" -gt 0 ]; then shift; fi

: "${AIRBYTE_RELEASE:?Set the Helm release name}"
: "${AIRBYTE_NAMESPACE:?Set the Airbyte namespace}"

if [ "$command" = render ]; then
  exec helm template "$AIRBYTE_RELEASE" "$chart" --namespace "$AIRBYTE_NAMESPACE" "$@"
fi

: "${AIRBYTE_KUBE_CONTEXT:?Set the Kubernetes context explicitly}"
helm_args=(--kube-context "$AIRBYTE_KUBE_CONTEXT" --namespace "$AIRBYTE_NAMESPACE")
kube_args=(--context "$AIRBYTE_KUBE_CONTEXT" --namespace "$AIRBYTE_NAMESPACE")
selector="app.kubernetes.io/instance=$AIRBYTE_RELEASE"

require_idle() {
  local live_jobs
  live_jobs="$(kubectl "${kube_args[@]}" get pods --all-namespaces -l 'airbyte=job-pod' \
    --field-selector='status.phase!=Succeeded,status.phase!=Failed' -o name)"
  if [ -n "$live_jobs" ]; then
    echo 'Airbyte workloads are still running. Drain them before changing the installation.' >&2
    exit 1
  fi
}

case "$command" in
  up)
    require_idle
    helm upgrade --install "$AIRBYTE_RELEASE" "$chart" "${helm_args[@]}" \
      --create-namespace --wait --timeout "${AIRBYTE_HELM_TIMEOUT:-15m}" "$@"
    ;;
  check)
    helm status "$AIRBYTE_RELEASE" "${helm_args[@]}"
    kubectl "${kube_args[@]}" get deployments,services,ingress -l "$selector"
    kubectl "${kube_args[@]}" get ingress airbyte-workload-read
    python3 "$here/notifications.py" check
    ;;
  stop)
    require_idle
    kubectl "${kube_args[@]}" scale deployment -l "$selector" --replicas=0
    ;;
  notifications)
    python3 "$here/notifications.py" configure
    ;;
  *)
    echo 'Usage: installation.sh {render|up|check|stop|notifications} [Helm flags for render/up]' >&2
    exit 2
    ;;
esac
