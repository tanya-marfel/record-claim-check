# Proxy image and local Kubernetes environment

This directory builds a Kroxylicious proxy image that carries the claim-check plugin, and describes a single-node [kind](https://kind.sigs.k8s.io/) environment to run it in. Everything here is for local development and testing. It is not a production deployment.

## Status

- The image builds from the plugin distribution ([ADR 0011](../docs/adr/0011-plugin-distribution-layout.md)). Run locally against a proxy configuration, it starts, loads the plugin, initializes the `ClaimCheck` filter, and answers `/livez`.
- The kind environment comes up on Docker Desktop (arm64): the three deployments become ready without restarts and `smoke.sh` passes. It produces three values through the proxy, reads them back through the proxy and straight from the broker, and checks the bucket. Store failures, a missing object, mapping reload, and start-up measurements under the CPU limit are not yet exercised, and only arm64 has been run.

## Prerequisites

Docker, [kind](https://kind.sigs.k8s.io/), `kubectl`, and JDK 21 for the Gradle wrapper. The first run pulls `kindest/node` (the default image of the installed kind), `apache/kafka:4.3.1`, and `localstack/localstack:4.9`, which is several hundred megabytes each.

## Build the image

```sh
deploy/docker/build-image.sh
```

This runs `./gradlew assemblePluginDirectory` and builds `claim-check-proxy:dev` from `deploy/docker/Dockerfile`. The Dockerfile starts from `quay.io/kroxylicious/proxy:0.25.0`, pinned by digest, and copies the plugin directory into `/opt/kroxylicious/classpath-plugins/claim-check/`. Keep that tag in step with `kroxylicious` in `gradle/libs.versions.toml`.

Check that the plugin directory repeats no class that the proxy image already supplies:

```sh
deploy/docker/check-classpath-overlap.sh quay.io/kroxylicious/proxy:0.25.0
```

The check exits non-zero, and does not print its success line, if any JAR in the plugin directory or in the image cannot be listed, or if the plugin directory holds no JAR.

## Run in kind

```sh
deploy/kind/up.sh
deploy/kind/down.sh
```

`up.sh` creates the `claim-check` cluster if it is missing, builds the image, loads it and the two dependency images into the node, applies `deploy/kind`, and waits for the three deployments. It takes the proxy image from the rendered manifests, so changing the image means changing `claim-check-proxy.yaml`, and it stops before creating a cluster if the manifests name no `claim-check-proxy` image. `down.sh` deletes the cluster.

Check the environment with a produce and fetch through the proxy:

```sh
deploy/kind/smoke.sh
```

It writes three values to a new `orders.smoke.<time>` topic through the proxy: 1,024 bytes, which is the threshold and stays in the record, then 1,025 and 5,000 bytes. It passes only if the proxy returns all three unchanged, the broker holds two `KRC1` envelopes and the 1,024-byte value, and the bucket holds exactly the two offloaded values under `claim-checks/<topic>/<sha256>`. It fails, instead of passing, when it cannot list the bucket or compute the expected keys, for example because LocalStack is down.

The scripts write their own kubeconfig to `build/kind/kubeconfig` and always pass it and the `kind-claim-check` context to `kubectl`. They never read or change your default kubeconfig. To inspect the cluster yourself:

```sh
export KUBECONFIG=build/kind/kubeconfig
kubectl --context kind-claim-check --namespace claim-check get pods
```

## What is deployed

| Deployment | Image | Role |
| --- | --- | --- |
| `kafka` | `apache/kafka:4.3.1` | One combined broker and controller in KRaft mode, on an `emptyDir` volume |
| `localstack` | `localstack/localstack:4.9` | S3 and STS emulation. An init script creates `example-claim-checks-orders` with a 30-day expiration rule on `claim-checks/` |
| `claim-check-proxy` | `claim-check-proxy:dev` | The proxy with the `claim-check` filter, limited to one CPU and 1 GiB so that start-up measurements reflect a constrained pod |

The proxy configuration and the storage mapping are ConfigMaps in `claim-check-proxy.yaml`. The mapping covers `orders.*` with a 1 KiB threshold so that small test values are offloaded. The filter chain contains only `claim-check`. Clients inside the cluster use `claim-check-proxy:9192` as the bootstrap address.

## Test-only settings

- The proxy reads `test` and `test` as its AWS credentials from the `localstack-test-credentials` Secret. They are LocalStack's placeholder values and work nowhere else. Do not put real credentials in this Secret.
- The S3 endpoint is plain HTTP (`http://localstack:4566`) through `endpointOverride`, which the store permits for test and development only. The proxy logs a warning about it.
- The proxy and Kafka listeners are plaintext, nothing is persisted, and every deployment has one replica.
- The mapping uses LocalStack's account `000000000000` so that the expected-bucket-owner check passes.
