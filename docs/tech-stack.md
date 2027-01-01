# Tech Stack

This document summarizes the language, build toolchain, libraries, testing tools, and deployment targets used by
`record-claim-check`. Dependency coordinates and versions live
in [gradle/libs.versions.toml](../gradle/libs.versions.toml); dependency declarations live
in [build.gradle.kts](../build.gradle.kts).

## Language and Build Toolchain

| Component               | Version / Tool                          | Purpose                                                                                                                          |
|-------------------------|-----------------------------------------|----------------------------------------------------------------------------------------------------------------------------------|
| Java                    | **JDK 21** (LTS)                        | Language runtime, enforced via Gradle Java toolchain (`records`, sealed interfaces, pattern matching `switch`)                   |
| Gradle Wrapper          | **9.8.2** (`./gradlew` / `gradlew.bat`) | Reproducible builds with Kotlin DSL (`build.gradle.kts`), version catalog (`gradle/libs.versions.toml`), and configuration cache |
| Foojay Toolchain Plugin | **1.0.0** (`settings.gradle.kts`)       | Automatic JDK 21 toolchain resolution when not pre-installed                                                                     |

Conventions:

- Declare all dependencies in `build.gradle.kts` and keep coordinates and versions in `gradle/libs.versions.toml`.
- Align proxy and AWS dependencies through `io.kroxylicious:kroxylicious-bom` and `software.amazon.awssdk:bom`.

Continuous integration is GitHub Actions ([build.yml](../.github/workflows/build.yml)): `./gradlew check` on
`ubuntu-latest` with Temurin JDK 21, for pull requests to `main` and pushes to `main`.

## Core Proxy and Runtime Dependencies

| Library                                                    | Version               | Scope                           | Role                                                                                                                                                                                   |
|------------------------------------------------------------|-----------------------|---------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `io.kroxylicious:kroxylicious-bom`                         | `0.25.0`              | `implementation(platform(...))` | Aligns all Kroxylicious API, runtime, and test-support artifacts                                                                                                                       |
| `io.kroxylicious:kroxylicious-api`                         | `0.25.0` (BOM)        | `compileOnly`                   | Filter interfaces (`ProduceRequestFilter`, `FetchResponseFilter`, `FilterFactory`), plugin annotations (`@Plugin`, `@PluginImplName`, `@PluginImplConfig`), and `FilterFactoryContext` |
| `io.kroxylicious:kroxylicious-kafka-message-tools`         | `0.25.0` (BOM)        | `implementation`                | `RecordStream` for batch-preserving produce/fetch record rewrites (not provided transitively by `kroxylicious-runtime:0.25.0`)                                                         |
| `org.apache.kafka:kafka-clients`                           | `4.3.1`               | `compileOnly`                   | Kafka protocol data types, record batches, and error codes (error behavior verified against 4.3.1 in [ADR 0004](adr/0004-fail-closed-on-storage-errors.md))                            |
| `com.fasterxml.jackson.dataformat:jackson-dataformat-yaml` | `2.22.3`              | `compileOnly`                   | YAML parsing for `FileMappingSource` (with SnakeYAML `2.5` hardened `LoaderOptions`); version matches `kroxylicious-runtime:0.25.0`                                                    |
| `io.micrometer:micrometer-core`                            | `1.17.1`              | `compileOnly`                   | Meters on the global registry that the proxy serves ([Metrics](filter.md#metrics)); version matches `kroxylicious-runtime:0.25.0`                                                      |
| `org.slf4j:slf4j-api`                                      | `2.0.20` (transitive) | Provided by proxy / AWS SDK     | Logging facade; concrete logging backend is supplied by the Kroxylicious proxy runtime                                                                                                 |

### Dependency Scoping for Proxy Libraries

Kroxylicious loads filter plugins into a proxy runtime that already supplies `kroxylicious-api`, `kafka-clients`,
Jackson/YAML (`2.22.3`), Micrometer (`1.17.1`), and SLF4J, so those remain `compileOnly`. `kroxylicious-kafka-message-tools` is not included
transitively by `kroxylicious-runtime:0.25.0`, so it is declared `implementation`. The AWS SDK modules, including both
HTTP clients, are `implementation` because the proxy runtime does not supply them. How these scopes become a plugin
distribution is described under [Plugin Distribution](#plugin-distribution).

## Cloud Storage and IAM Dependencies

| Library                                        | Version        | Scope                           | Role                                                                                                                                                                                                                                                               |
|------------------------------------------------|----------------|---------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `software.amazon.awssdk:bom`                   | `2.33.0`       | `implementation(platform(...))` | Aligns AWS SDK v2 modules                                                                                                                                                                                                                                          |
| `software.amazon.awssdk:s3`                    | `2.33.0` (BOM) | `implementation`                | S3 object uploads/downloads and AWS `Region` metadata for mapping validation                                                                                                                                                                                       |
| `software.amazon.awssdk:sts`                   | `2.33.0` (BOM) | `implementation`                | Per-mapping `sts:AssumeRole` credentials providers ([ADR 0009](adr/0009-assume-one-role-per-storage-mapping.md))                                                                                                                                                   |
| `software.amazon.awssdk:netty-nio-client`      | `2.33.0` (BOM) | `implementation`                | Async HTTP client backing `S3AsyncClient`; `software.amazon.awssdk:s3` does not bring it transitively, and without it the async client fails to build ([ADR 0007](adr/0007-shared-nonblocking-object-store.md))                                                    |
| `org.reactivestreams:reactive-streams`         | `1.0.4`        | `implementation`                | Subscriber and Subscription types for the SDK's streaming response API; the store subscribes to `GetObject` response bodies itself so a download can be bounded and cancelled while it arrives ([ADR 0010](adr/0010-pluggable-mapping-source-and-object-store.md)) |
| `software.amazon.awssdk:url-connection-client` | `2.33.0` (BOM) | `implementation`                | Sync HTTP client for the `StsClient` that `StsAssumeRoleCredentialsProvider` refreshes credentials with; first and stale resolutions run on the store's executor and background prefetch on the SDK's refresh thread, never on a filter thread ([ADR 0009](adr/0009-assume-one-role-per-storage-mapping.md))                     |

## Plugin Distribution

The proxy loads a third-party plugin from `classpath-plugins/<plugin-name>/` onto a classpath it shares with every other
plugin, without classloader isolation ([ADR 0011](adr/0011-plugin-distribution-layout.md)). Two Gradle tasks build what
goes there:

| Task                      | Output                                              | Purpose                                                                                                                            |
|---------------------------|-----------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------|
| `assemblePluginDirectory` | `build/plugin/claim-check/`                         | The plugin JAR plus the libraries on `runtimeClasspath` that the proxy does not supply                                             |
| `pluginZip`               | `build/distributions/record-claim-check-plugin.zip` | The same directory under one top-level `claim-check/` directory, ready to unzip into `classpath-plugins/`; also part of `assemble` |

- **Proxy-supplied libraries are excluded.** The build-only `proxySupplied` configuration holds `kroxylicious-runtime`,
  and a library whose group and module appear in its dependency graph, at any version, is left out of the distribution.
  `kroxylicious-kafka-message-tools` is bundled because that graph does not contain it, although the 0.25.0 image's
  `libs/` also carries it at the same version. `modulesOnlyTheProxyImageSupplies` in `build.gradle.kts` names the
  libraries that the image carries beyond that graph, currently `commons-codec`.
- **Netty is pinned.** Every `io.netty` module on `runtimeClasspath` and `testRuntimeClasspath` is forced to the
  `netty-common` version in the proxy's graph (4.2.18.Final with Kroxylicious 0.25.0). Modules the proxy does not supply
  but the AWS async HTTP client needs, such as `netty-codec-http2`, are bundled at that version.
- **Verification:** `PluginDistributionTest` runs in `./gradlew check` against the directory and zip that these tasks
  build.
- **Image:** `deploy/docker/Dockerfile` copies the directory into the pinned `quay.io/kroxylicious/proxy:0.25.0`, and
  `deploy/docker/check-classpath-overlap.sh` reports every class that the directory repeats from a different JAR in that
  image.

### No Kubernetes Dependency in Core

Per [ADR 0010](adr/0010-pluggable-mapping-source-and-object-store.md), the core artifact intentionally has **no**
Kubernetes client dependency. Kubernetes integration uses either a controller projecting `StorageMapping` CRDs to the
file read by `FileMappingSource`, or a separate optional module implementing
`io.github.tm.claimcheck.spi.MappingSourceFactory`.

## Testing Stack

| Library                                                 | Version                                           | Scope                                                                        | Role                                                                                                                                                                           |
|---------------------------------------------------------|---------------------------------------------------|------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `org.junit.jupiter:junit-jupiter`                       | `6.1.3`                                           | `testImplementation`                                                         | Unit and integration test framework (`@Test`, `@ParameterizedTest`, `@TempDir`)                                                                                                |
| `io.micrometer:micrometer-core`                         | `1.17.1`                                          | `testImplementation`                                                         | `SimpleMeterRegistry` and `MockClock`, to read what the filter counts and times                                                                                                |
| `org.junit.platform:junit-platform-launcher`            | `6.1.3`                                           | `testRuntimeOnly`                                                            | JUnit Platform test execution under Gradle                                                                                                                                     |
| `io.kroxylicious:kroxylicious-filter-test-support`      | `0.25.0` (BOM)                                    | `testImplementation`                                                         | Unit test helpers and assertions for Kafka protocol filters                                                                                                                    |
| `io.kroxylicious:kroxylicious-integration-test-support` | `0.25.0` (BOM)                                    | `testImplementation`                                                         | In-VM Kroxylicious proxy and real Kafka producer/consumer integration tests (also brings in Netty, AssertJ, Awaitility, and Testcontainers)                                    |
| `io.kroxylicious:kroxylicious-runtime`                  | `0.25.0` (BOM)                                    | `testRuntimeOnly` (and transitive test compile via integration test support) | Runs real Kroxylicious plugin discovery (`ServiceBasedPluginFactoryRegistry`, `NettyFilterContext`, `ConfigParser`) and YAML parsing during tests                              |
| `org.apache.kafka:kafka_2.13`                           | `4.3.1`                                           | `testRuntimeOnly`                                                            | Provides the in-VM KRaft Kafka broker for `InVMKafkaCluster` integration tests (`ClaimCheckFilterIntegrationTest`) without Docker                                              |
| `org.apache.kafka:kafka-clients`                        | `4.3.1`                                           | `loadTestImplementation`                                                     | Producers, consumers, and admin client of the load generator. At run time the `apache/kafka` image supplies it                                                                 |
| `org.testcontainers:testcontainers`                     | `2.0.5` (transitive via integration test support) | `testImplementation`                                                         | Runs the disposable LocalStack container (`localstack/localstack:4.9`) behind `S3StoreIntegrationTest`, and builds and runs the containers of `e2eImage`; the core module is used directly, with no LocalStack module dependency |

Tests must remain deterministic and must never require production AWS credentials or a personal AWS account.

- **AWS settings:** The Gradle `test` task removes every `AWS_*` variable from the test environment, along with
  `JAVA_TOOL_OPTIONS`, `JDK_JAVA_OPTIONS`, and `_JAVA_OPTIONS`, which can set `aws.*` system properties directly or
  through an options file. It also points the AWS SDK's shared files at a path that does not exist, so a developer's own
  AWS settings cannot change a result.
- **LocalStack:** `S3StoreIntegrationTest` targets a disposable LocalStack container with static test credentials and is
  skipped when no Docker daemon is reachable, so `./gradlew check` passes with or without Docker.
- **Proxy image:** The classes tagged `proxy-image` run the packaged proxy image with `apache/kafka:4.3.1` and
  `localstack/localstack:4.9` containers on an internal Docker network, which has no route out. The Kafka clients are the
  console tools in the broker's container. `check` leaves these classes out; `./gradlew e2eImage` runs only them, needs a
  reachable Docker daemon, and fails without one. CI runs it in its own job.
- **Deploy scripts:** `DeployScriptsTest` runs the scripts under `deploy/` (the overlap check, `up.sh`, `smoke.sh`, and
  `measure-first-use.sh`) against stand-in `docker`, `kind`, `kubectl`, and Kafka commands, so it needs neither Docker
  nor a cluster, only `sh`, `unzip`, `join`, `sed`, `awk`, and `perl`. The longer stand-ins are shell scripts under
  `src/test/resources/deploy-stubs/`, each checked with `sh -n`; the test writes the short ones itself.
- **End-to-end harness:** `KindEnvironmentTest` runs the harness's port forwarding and its stopping and restoring of
  LocalStack against a stand-in `kubectl` in the same way.
- **Load test harness:** `LoadGeneratorScenariosTest` runs every scenario of the load generator against an in-VM broker
  and proxy with the in-memory store, `LoadTestScriptTest` runs `deploy/loadtest/loadtest.sh` against a stand-in
  `docker`, and `StoreDelayRelayTest` runs the delay relay in front of an in-VM HTTP server. None of them needs Docker.
- **Windows:** `DeployScriptsTest`, `KindEnvironmentTest`, and `LoadTestScriptTest` are skipped there, where their POSIX
  shell scripts do not run.
- **End-to-end scenarios:** The classes tagged `kind-e2e` (`io.github.tm.claimcheck.e2e`) need the kind cluster from
  `deploy/kind/up.sh`. `check` leaves them out, and `./gradlew e2eKind` runs only them with the same Kafka clients,
  through `kubectl port-forward` and the private kubeconfig.

## Local and Deployment Stack

- **Local end-to-end cluster (smoke test and `e2eKind` scenarios pass on arm64):** `kind` (Kubernetes in Docker) with
  one combined KRaft node, LocalStack for S3 and STS with a lifecycle expiration rule, and the proxy image from
  `deploy/docker` with ConfigMap-mounted proxy configuration and mappings file.
  See [deploy/README.md](../deploy/README.md).

| Image                        | Version                             | Role                                                                                     |
|------------------------------|-------------------------------------|------------------------------------------------------------------------------------------|
| `quay.io/kroxylicious/proxy` | `0.25.0`, pinned by digest          | Base of the proxy image; keep in step with `kroxylicious` in `gradle/libs.versions.toml` |
| `apache/kafka`               | `4.3.1`                             | The single KRaft node behind the proxy                                                   |
| `localstack/localstack`      | `4.9`                               | S3 and STS emulation, the same image as `S3StoreIntegrationTest`                         |
| `kindest/node`               | the default of the installed `kind` | The kind node                                                                            |

LocalStack stands in for the planned MinIO because the store calls `sts:AssumeRole` per mapping and the LocalStack suite
already exercises that path; MinIO was not tried. A plain Kafka image stands in for the planned Strimzi because the
filter does not depend on the operator, which would add an operator, its CRDs, and more images to a memory-limited local
Docker VM.

- **Load test (rehearsed against LocalStack on arm64 only):** Docker Compose runs `apache/kafka:4.3.1`, the proxy
  image, the load generator on a second `apache/kafka` container, and, for a rehearsal, `localstack/localstack:4.9` on a
  network with no route out. A rehearsal can add S3 latency with a relay from the load generator's jar, on a third
  `apache/kafka` container. Against AWS it is meant for one EC2 host in the bucket's region. See the
  [load test runbook](guides/load-test.md).
- **Cloud verification (planned):** Amazon EKS with IAM Roles for Service Accounts (IRSA) for the proxy role (`sts:AssumeRole`
  only) and team-owned IAM roles and encrypted S3 buckets.

## Upgrade Verification Checklist

When upgrading `kroxylicious` or `kafka-clients` in `gradle/libs.versions.toml`:

1. Re-verify Kafka Java producer/consumer handling of `REQUEST_TIMED_OUT`, `MESSAGE_TOO_LARGE`, `UNKNOWN_SERVER_ERROR`,
   and `CORRUPT_MESSAGE` ([ADR 0004](adr/0004-fail-closed-on-storage-errors.md)).
2. Keep `jackson-dataformat-yaml` and `micrometer-core` aligned with the versions provided by `kroxylicious-runtime`.
3. Re-run `./gradlew check` and verify plugin discovery (`FileMappingSourceTest`) and `RecordStream` compatibility.
4. Confirm that `PluginDistributionTest` passes and that the Netty version the proxy supplies still works with the AWS
   async HTTP client in the LocalStack suite ([ADR 0011](adr/0011-plugin-distribution-layout.md)).
5. Update the proxy image tag and digest in `deploy/docker/Dockerfile`, then run
   `deploy/docker/check-classpath-overlap.sh` against the new image and add any library it reports to
   `modulesOnlyTheProxyImageSupplies`.
