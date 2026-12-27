#!/usr/bin/env bash
# Runs ClipForge on a local kind cluster. Safe to repeat after a code change.
set -euo pipefail
cd "$(dirname "$0")/.."
# A file of its own, so your usual kubectl context stays as it is.
export KUBECONFIG=$PWD/deploy/k8s/.kubeconfig
keda=2.21.2

if ! kind get clusters 2>/dev/null | grep -qx clipforge; then
  if [[ -n $(docker compose ps -q) ]]; then
    echo "The Compose stack uses the same ports. Run 'make down' first; its data is kept." >&2
    exit 1
  fi
  kind create cluster --config deploy/k8s/kind/cluster.yaml --wait 90s
fi

docker compose build
services=(api-gateway clip-service upload-service feed-service transcode-worker web)
kind load docker-image --name clipforge "${services[@]/#/clipforge-}"

kubectl apply --server-side -f "https://github.com/kedacore/keda/releases/download/v$keda/keda-$keda.yaml" >/dev/null
kubectl apply -k deploy/k8s/kind/infra
kubectl -n clipforge-infra wait --for=condition=Available deployment --all --timeout=300s
kubectl -n keda wait --for=condition=Available deployment --all --timeout=300s

kubectl apply -k deploy/k8s/kind
kubectl -n clipforge rollout restart deployment >/dev/null # the image tag never changes
for s in "${services[@]}"; do kubectl -n clipforge rollout status "deployment/$s" --timeout=300s; done
echo
echo "ClipForge is at http://localhost:3000"
echo "For kubectl: export KUBECONFIG=$KUBECONFIG"
