#!/bin/sh
set -eu

repository_root=$(cd "$(dirname "$0")/../.." && pwd)
cluster=${CLUSTER_NAME:-claim-check}

KUBECONFIG=${KUBECONFIG_FILE:-$repository_root/build/kind/kubeconfig}
export KUBECONFIG

kind delete cluster --name "$cluster"
