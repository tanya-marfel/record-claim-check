# Proxy image and local Kubernetes environment

This directory builds a Kroxylicious proxy image that carries the claim-check plugin, and describes a
single-node [kind](https://kind.sigs.k8s.io/) environment to run it in. Everything here is for local development and
testing. It is not a production deployment.

## Status

- The image builds from the plugin distribution ([ADR 0011](../docs/adr/0011-plugin-distribution-layout.md)). Run
  locally against a proxy configuration, it starts, loads the plugin, initializes the `ClaimCheck` filter, and answers
  `/livez`.
- The kind environment comes up on Docker Desktop (arm64): the three deployments become ready without restarts and
  `smoke.sh` passes. It produces three values through the proxy, reads them back through the proxy and straight from the
  broker, and checks the bucket.
- `./gradlew e2eKind` runs the end-to-end scenarios against it with real Kafka clients: round trips, boundaries, an
  unavailable store, a missing, altered, or truncated object, untrusted references, and a mapping reload. They pass on
  arm64, which is the only architecture run. Start-up and shutdown costs under the CPU limit are not
  asserted: [the measurement runbook](../docs/guides/measuring-accepted-risks.md) describes how to capture them.

## Prerequisites

Docker, [kind](https://kind.sigs.k8s.io/), `kubectl`, and JDK 21 for the Gradle wrapper. The first run pulls
`kindest/node` (the default image of the installed kind), `apache/kafka:4.3.1`, and `localstack/localstack:4.9`, which
is several hundred megabytes each.

## Build the image

```sh
deploy/docker/build-image.sh
```

This runs `./gradlew assemblePluginDirectory` and builds `claim-check-proxy:dev` from `deploy/docker/Dockerfile`. The
Dockerfile starts from `quay.io/kroxylicious/proxy:0.25.0`, pinned by digest, and copies the plugin directory into
`/opt/kroxylicious/classpath-plugins/claim-check/`. Keep that tag in step with `kroxylicious` in
`gradle/libs.versions.toml`.

Check that the plugin directory repeats no class that the proxy image already supplies:

```sh
deploy/docker/check-classpath-overlap.sh quay.io/kroxylicious/proxy:0.25.0
```

The check exits non-zero, and does not print its success line, if any JAR in the plugin directory or in the image cannot
be listed, or if the plugin directory holds no JAR.

## Check the plaintext guard in the image

```sh
./gradlew e2eImage
```

`ProxyIdentityTransportGuard` stops a plaintext request while the proxy obtains its own identity, and it does so only if
the AWS SDK in the proxy finds it on the plugin classpath. This task checks that in the packaged image. It builds
`claim-check-proxy:e2e` from `deploy/docker/Dockerfile` and runs it with Kafka and LocalStack in containers. It needs
Docker, but no kind cluster, AWS account, or AWS credentials, and the containers' network has no route out. `check`
leaves it out. [CI](../.github/workflows/build.yml) runs it on every pull request and push to `main`.

The proxy gets its identity from a placeholder web identity token, so the default credential chain calls STS through an
SDK client of its own. Two scenarios run:

- With `allowPlaintextEndpoint: true`, a value at the threshold and a value above it are consumed unchanged, and the
  broker holds the second as an envelope.
- With an `https` `endpointOverride` and `allowPlaintextEndpoint` unset, an `http` `endpoint_url` is added to the shared
  AWS configuration file after startup. The producer fails, LocalStack receives no STS role request, the broker holds no
  record, and the proxy logs the refusal at `ERROR` without the endpoint.

If the image lacks the guard, the second scenario fails: LocalStack receives the STS request, and no refusal is logged.

## Run in kind

```sh
deploy/kind/up.sh
deploy/kind/down.sh
```

`up.sh` creates the `claim-check` cluster if it is missing, builds the image, loads it and the two dependency images
into the node, applies `deploy/kind`, and waits for the three deployments. It takes the proxy image from the rendered
manifests, so changing the image means changing `claim-check-proxy.yaml`, and it stops before creating a cluster if the
manifests name no `claim-check-proxy` image. `down.sh` deletes the cluster.

Check the environment with a produce and fetch through the proxy:

```sh
deploy/kind/smoke.sh
```

It writes three values to a new `orders.smoke.<time>` topic through the proxy: 1,024 bytes, which is the threshold and
stays in the record, then 1,025 and 5,000 bytes. It passes only if the proxy returns all three unchanged, the broker
holds two `KRC1` envelopes and the 1,024-byte value, and the bucket holds exactly the two offloaded values under
`claim-checks/<topic>/<sha256>`. It compares each value byte for byte, so a value with a single byte replaced, even by a
NUL byte, fails the run. It fails, instead of passing, when it cannot list the bucket or compute the expected keys, for
example because LocalStack is down.

## End-to-end scenarios

With the cluster from `up.sh` running:

```sh
./gradlew e2eKind
```

The task runs the test classes tagged `kind-e2e`. `./gradlew check` leaves them out, and `e2eKind` is not part of it.
Add `--tests '*StoreFailureKindE2eTest'` to run one class. The scenarios use the Kafka Java clients, so a clean run
needs `kubectl` on the `PATH` and the local ports 9092 and 9192 to 9195 free.

Inside the cluster the proxy advertises `claim-check-proxy:<port>` and the broker `kafka:9092`. The task starts
`kubectl port-forward` for both, through the private kubeconfig, and starts the test JVM with
`-Djdk.net.hosts.file=deploy/kind/e2e.hosts`, which resolves those two names to `127.0.0.1`. The tests refuse any
context that does not start with `kind-`. `CLUSTER_NAME` and `KUBECONFIG_FILE` change the cluster and kubeconfig, as for
the scripts.

| Class                      | Scenarios                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
|----------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `ClaimCheckKindE2eTest`    | A 5 MiB value restored through the proxy while the broker holds only an envelope and the bucket holds the object. A value of exactly the threshold, an empty value, and a tombstone stay in the record. Key, headers, and timestamp survive. Identical values share one object. One hundred records of mixed sizes come back intact and in order.                                                                                                                  |
| `StoreFailureKindE2eTest`  | A missing, altered, or truncated object fails the consumer with a corrupt-message error, and an envelope that is malformed or names an unknown storage ID is never returned. With LocalStack stopped, a produce times out and leaves nothing on the broker, and a consumer retries without an application error and receives the value after the store returns. After the damaged-object and store-outage scenarios, the proxy log holds no payload and no digest. |
| `MappingReloadKindE2eTest` | A changed ConfigMap takes effect without a restart, an invalid one is reported and the last good mappings stay in force, and restoring the original takes effect again.                                                                                                                                                                                                                                                                                            |

The failure scenarios scale the `localstack` deployment to zero and back, and the reload scenario edits the
`claim-check-mappings` ConfigMap and puts it back. LocalStack keeps nothing across a restart, so objects stored before
such a scenario are gone afterwards, and the scenarios put back the objects they need. A run that is killed part-way can
leave LocalStack scaled to zero or the mapping edited. Applying the manifests again restores both: `deploy/kind/up.sh`
does it, or `kubectl --kubeconfig build/kind/kubeconfig --context kind-claim-check apply --kustomize deploy/kind` does
it alone. Kubernetes projects a changed ConfigMap into a pod after a delay of up to about a minute, so the reload
scenario takes a few minutes.

The scenarios exercise a successful offload, restore, and failure handling in the real proxy, image, and cluster. To
measure what the first use of a region and a shutdown cost under the proxy's CPU limit, run
`deploy/kind/measure-first-use.sh`, which restarts the proxy several times and prints the latency of the first large
produce, the wait of other connections meanwhile, and the log lines of the client
build. [The runbook](../docs/guides/measuring-accepted-risks.md) explains the columns and how to point the script at
another deployment. They do not stand in for a deployment review: the `kind` cluster has one CPU-limited proxy, a
plaintext emulator, and no real network.

The scripts write their own kubeconfig to `build/kind/kubeconfig` and always pass it and the `kind-claim-check` context
to `kubectl`. They never read or change your default kubeconfig. To inspect the cluster yourself:

```sh
export KUBECONFIG=build/kind/kubeconfig
kubectl --context kind-claim-check --namespace claim-check get pods
```

## Load test

`deploy/loadtest` runs the proxy image, one broker, and a load generator in Docker Compose, without kind. It runs
against LocalStack as a rehearsal or against S3, as [the load test runbook](../docs/guides/load-test.md) describes
([design](../docs/load-testing.md), [reference](../docs/load-test-reference.md)):

```sh
deploy/loadtest/loadtest.sh deploy/loadtest/local.env all
```

`S3_DELAY_MILLIS` in the env file [slows the rehearsal's store](../docs/guides/load-test.md#rehearse-a-slow-store).

## What is deployed

| Deployment          | Image                       | Role                                                                                                                          |
|---------------------|-----------------------------|-------------------------------------------------------------------------------------------------------------------------------|
| `kafka`             | `apache/kafka:4.3.1`        | One combined broker and controller in KRaft mode, on an `emptyDir` volume                                                     |
| `localstack`        | `localstack/localstack:4.9` | S3 and STS emulation. An init script creates `example-claim-checks-orders` with a 30-day expiration rule on `claim-checks/`   |
| `claim-check-proxy` | `claim-check-proxy:dev`     | The proxy with the `claim-check` filter, limited to one CPU and 1 GiB so that start-up measurements reflect a constrained pod |

The proxy configuration and the storage mapping are ConfigMaps in `claim-check-proxy.yaml`. The mapping covers
`orders.*` with a 1 KiB threshold so that small test values are offloaded. The filter chain contains only `claim-check`.
Clients inside the cluster use `claim-check-proxy:9192` as the bootstrap address.

## Test-only settings

- The proxy reads `test` and `test` as its AWS credentials from the `localstack-test-credentials` Secret. They are
  LocalStack's placeholder values and work nowhere else. Do not put real credentials in this Secret.
- The S3 endpoint is plain HTTP (`http://localstack:4566`) through `endpointOverride`. The proxy starts with it only
  because `claim-check-proxy.yaml` sets `allowPlaintextEndpoint: true`, and it logs a warning about it. Do not copy
  that setting into a production configuration. A manifest of your own that points at an `http` store needs it too
  ([upgrading](../docs/filter.md#upgrading-a-configuration-with-an-http-endpoint)).
- The proxy and Kafka listeners are plaintext, nothing is persisted, and every deployment has one replica.
- The mapping uses LocalStack's account `000000000000` so that the expected-bucket-owner check passes.
