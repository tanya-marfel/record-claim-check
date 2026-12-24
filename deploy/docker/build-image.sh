#!/bin/sh
set -eu

repository_root=$(cd "$(dirname "$0")/../.." && pwd)
image=${1:-claim-check-proxy:dev}

"$repository_root/gradlew" --project-dir "$repository_root" assemblePluginDirectory
docker build \
    --file "$repository_root/deploy/docker/Dockerfile" \
    --tag "$image" \
    "$repository_root/build/plugin"

echo "Built $image"
