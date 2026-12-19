#!/bin/sh
set -eu

repository_root=$(cd "$(dirname "$0")/../.." && pwd)
cluster=${CLUSTER_NAME:-claim-check}
namespace=claim-check

KUBECONFIG=${KUBECONFIG_FILE:-$repository_root/build/kind/kubeconfig}
export KUBECONFIG
mkdir -p "$(dirname "$KUBECONFIG")"

rendered_images() {
    kubectl kustomize "$repository_root/deploy/kind" | awk '$1 == "image:" { print $2 }'
}

proxy_image=$(rendered_images | grep -E '^claim-check-proxy:') ||
    {
        echo "deploy/kind does not reference a claim-check-proxy image" >&2
        exit 1
    }

cluster_exists() {
    kind get clusters | grep -qx "$cluster"
}

if ! cluster_exists; then
    kind create cluster --name "$cluster" --config "$repository_root/deploy/kind/kind-cluster.yaml"
fi
kind export kubeconfig --name "$cluster"

cluster_kubectl() {
    kubectl --kubeconfig "$KUBECONFIG" --context "kind-$cluster" "$@"
}

dependency_images() {
    rendered_images | grep -vx "$proxy_image"
}

load_dependency_images() {
    for dependency_image in $(dependency_images); do
        docker image inspect "$dependency_image" >/dev/null 2>&1 || docker pull "$dependency_image"
        kind load docker-image "$dependency_image" --name "$cluster"
    done
}

"$repository_root/deploy/docker/build-image.sh" "$proxy_image"
kind load docker-image "$proxy_image" --name "$cluster"
load_dependency_images

cluster_kubectl apply --kustomize "$repository_root/deploy/kind"
cluster_kubectl --namespace "$namespace" rollout restart deployment/claim-check-proxy

for deployment in kafka localstack claim-check-proxy; do
    cluster_kubectl --namespace "$namespace" rollout status "deployment/$deployment" --timeout=300s
done

echo "Ready: kubeconfig $KUBECONFIG, context kind-$cluster, namespace $namespace"
