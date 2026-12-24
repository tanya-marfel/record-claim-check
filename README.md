# record-claim-check

A claim check filter for Apache Kafka® built with Kroxylicious. The filter stores large record values in object storage
(target: Amazon S3) and passes compact binary references through Kafka, then restores the original values before
delivering records to consumers.

## Status

The core filter, plugin SPIs, mapping resolver, production S3 store, plugin distribution, proxy image, a local
Kubernetes environment with a smoke test and end-to-end scenarios, and test suites are implemented; measuring the
accepted risks under a deployment's limits and operational hardening are next.

Implemented and tested:

- **`KRC1` binary envelope codec** (`io.github.tm.claimcheck.envelope`): encodes, decodes, and validates the binary
  claim-check envelope with zero Kafka or S3 dependencies.
- **Pluggable Kroxylicious SPIs** (`io.github.tm.claimcheck.spi`): stateless `MappingSourceFactory` and
  `ObjectStoreFactory` plugin contracts, `StorageTarget`, and `ObjectStoreException` (with fixed
  `ObjectStoreException.Reason` outcomes).
- **Storage mappings and resolver** (`io.github.tm.claimcheck.mapping`): mapping validation, fail-closed glob topic
  ownership enforcement, immutable `MappingSnapshot`, lock-free `StorageResolver`, and the built-in `FileMappingSource`
  YAML plugin with background reload watching.
- **Non-blocking `ClaimCheck` filter** (`io.github.tm.claimcheck`): `ClaimCheck` (`FilterFactory`), `ClaimCheckConfig`,
  and `ClaimCheckFilter` (`ProduceRequestFilter` and `FetchResponseFilter`) using `RecordStream` to preserve record
  metadata, headers, compression, control batches, and producer fields, resolving Fetch/Produce v13+ topic IDs
  asynchronously, verifying restored size and SHA-256, and
  enforcing [ADR 0004](docs/adr/0004-fail-closed-on-storage-errors.md) fail-closed error codes.
- **`S3ObjectStore`** (`io.github.tm.claimcheck.store`): non-blocking AWS SDK v2 `S3AsyncClient` plugin that assumes
  each mapping's IAM role through STS, sends the `roleArn` account as the expected bucket owner, groups each region's S3
  client, STS client, and assumed-role providers in a size-bounded cache so they are closed together and away from the
  event loop, streams downloads under the size the record's envelope declares, bounds call and attempt timeouts,
  retries, and the queues behind credential resolution and resource cleanup, and maps SDK failures onto the fixed
  `ObjectStoreException.Reason` outcomes.
- **Plugin distribution**: `./gradlew pluginZip` builds `build/distributions/record-claim-check-plugin.zip`. Its one
  `claim-check/` directory holds the plugin JAR and the libraries the proxy does not supply, and unzipping it into the
  proxy's `classpath-plugins/` directory installs the plugin. Libraries the proxy already supplies are left out, and
  Netty is pinned to the proxy's version because plugins share the proxy's classpath
  ([ADR 0011](docs/adr/0011-plugin-distribution-layout.md)). `PluginDistributionTest` checks the layout, the service
  registrations, and the bundled libraries. `deploy/docker` builds a proxy image from it, and `deploy/kind` holds
  manifests for a local kind cluster ([deploy/README.md](deploy/README.md)). In the local kind cluster, a smoke test
  produces values through the proxy and reads them back, and `./gradlew e2eKind` runs end-to-end scenarios with real
  Kafka clients: round trips, the threshold boundary, an unavailable store, a missing or altered object, untrusted
  references, and a mapping reload.
- **Automated unit and in-VM integration tests**: verified with a test-only `InMemoryObjectStore` plugin (`src/test`),
  an in-VM KRaft Kafka 4.3.1 broker with real Java `KafkaProducer` and `KafkaConsumer` clients, and a disposable
  LocalStack container exercising the real S3 and STS calls.

Still planned:

- **Measurements of start-up and shutdown cost in a deployment.** The kind scenarios assert behavior, not
  cost. [The measurement runbook](docs/guides/measuring-accepted-risks.md) and `deploy/kind/measure-first-use.sh` say
  how to capture how long the first use of a region takes under the proxy's CPU limit, what other connections wait
  meanwhile, and how long shutdown takes. A rehearsal in the kind environment produced one sample from one laptop, which
  bounds nothing for a deployment. [ADR 0011](docs/adr/0011-plugin-distribution-layout.md) lists what remains
  unverified.
- **Deployment-specific review of accepted risks.** Event-loop stalls on first use of a client and the risks of client
  eviction and shutdown are accepted, and the local-emulator and loopback tests cannot establish their production
  impact, so a person who knows the deployment must review them before production traffic.
  See [Accepted Risks Requiring Deployment Review](docs/architecture.md#accepted-risks-requiring-deployment-review).
- **Further operational hardening**: in-flight concurrency bounds across partitions, and metrics. The first use of a
  region or topic builds its AWS client and credentials provider on the thread that asked, which reads the shared
  configuration profile from disk and starts an HTTP client, so that one request can stall its event loop while it
  builds, along with any request for the same region or topic that arrives meanwhile; requests for other keys do not
  wait, because the build runs outside the cache's lock. Building the clients was measured at roughly 240 ms for the
  very first region in a JVM and 1.3–2.2 ms for each region after it, with a credentials provider under 1 ms after the
  first and a warm lookup around 0.02 ms: the first region pays the SDK's one-time class loading, which any first use in
  the process pays, and a later region pays little. Those are single samples from one idle developer machine with a warm
  page cache, so they indicate the shape of the stall and bound nothing: a proxy under a container CPU limit, starting
  on a cold page cache, or competing with a busy event loop can be slower, and no timeout or cap applies to a build.
  Bounding it means moving the build off the filter thread, which is left for later. The default credential chain is not
  part of this cost; it is built once in the constructor and resolved when a request is signed, on the credentials
  executor rather than on an event loop. Moving the build off the filter thread is left for later. A download is held in
  memory while it is verified, bounded by the envelope's declared size (itself bounded by `maxValueBytes`) rather than
  by what the bucket happens to hold. A mapping reload does not reach the object store's caches: a role or region that
  the mappings no longer name keeps its cached client and assumed-role provider, and that provider keeps refreshing its
  STS session on a schedule, until cache pressure evicts it or the proxy stops. Nothing uses those credentials and the
  caches stay bounded, but the session stays warm and its refreshes stay in CloudTrail. Invalidating on a mapping change
  needs a notification across the object-store plugin boundary that ADR 0010 does not define.

Target behavior is defined in [docs/filter.md](docs/filter.md).
See [docs/architecture.md](docs/architecture.md), [docs/tech-stack.md](docs/tech-stack.md), and [docs/adr](docs/adr) for
component layout, dependencies, and accepted decisions.

## Behavior

The filter runs in a Kroxylicious proxy between Kafka clients and brokers:

1. On produce, store a record value strictly larger than the topic's threshold in the bucket its team registered (keyed
   by `{keyPrefix}{topic}/{sha256hex}`), and replace it with a `KRC1` binary envelope.
2. Write the record containing that envelope to Kafka. Keys, headers, timestamps, tombstones, empty values, control
   batches, compression, and producer fields stay on the record.
3. On fetch, retrieve the object from storage, verify its size and SHA-256 against the envelope, and replace the
   envelope with the original value before returning the record to the consumer.

Producers and consumers connect through the proxy without changes to application code or serializers. A client that
reads the broker directly sees `KRC1` envelopes.

Teams own topics. A team that expects large payloads registers a storage mapping for its topics: a bucket and the IAM
role the proxy assumes to reach it. Topics without an active mapping are not offloaded, and topics with small messages
do not need the proxy.

A failed upload fails the produce (`REQUEST_TIMED_OUT` or `MESSAGE_TOO_LARGE`, or connection closure on `acks=0`). A
failed download fails only the affected fetch partition (`UNKNOWN_SERVER_ERROR` or `CORRUPT_MESSAGE`). The filter never
deletes objects; bucket lifecycle expiration must cover topic retention.

The storage mapping, envelope layout, object key format, failure codes, and configuration are defined
in [docs/filter.md](docs/filter.md).

## Development

Use JDK 21 and the Gradle wrapper included in the repository. A separate Gradle installation is not required. The first
build requires network access to download Gradle and dependencies.

Run the following commands from the repository root. On Windows, use `gradlew.bat` in place of `./gradlew`.

Build the library and run checks:

```sh
./gradlew build
```

Run tests:

```sh
./gradlew test
```

Run all configured verification tasks:

```sh
./gradlew check
```

Build the plugin distribution that is installed into a proxy:

```sh
./gradlew pluginZip
```

To build the proxy image that carries the plugin, or to run it in a local kind cluster,
see [deploy/README.md](deploy/README.md).

`./gradlew check` runs the unit test suites, the in-VM KRaft Kafka integration tests using the test-only
`InMemoryObjectStore`, and the checks of the plugin distribution. External Kafka brokers, S3 buckets, and AWS
credentials are never required.

`S3StoreIntegrationTest` additionally round-trips objects through a
disposable [LocalStack](https://www.localstack.cloud/) container, exercising the real `sts:AssumeRole` and S3 calls. It
needs a reachable Docker daemon and is skipped when there is none, so `./gradlew check` passes without Docker. The
container and its bucket are discarded when the test finishes.

The build uses JUnit Jupiter and includes Kroxylicious filter and integration test support. Add production sources under
`src/main/java`, tests under `src/test/java`, and test resources under `src/test/resources`.

Dependency versions are maintained in `gradle/libs.versions.toml`; dependencies are declared in `build.gradle.kts`.

## Contributing

Keep changes focused and include tests for new behavior and bug fixes. Run `./gradlew check` before submitting code
changes, and use Conventional Commits for commit messages, for example `feat(filter): add record value offloading`.

Pull requests targeting `main`, and pushes to `main`, run the [Build workflow](.github/workflows/build.yml) on GitHub
Actions, which executes `./gradlew check` on `ubuntu-latest` with Temurin JDK 21. It requires no Kafka broker, S3
bucket, or AWS credentials; the GitHub runner provides Docker, so the LocalStack store test runs there as well. When a
run fails, the Gradle test reports are uploaded to it as a `test-reports` artifact.

See [AGENTS.md](AGENTS.md) for repository conventions, testing requirements, and security guidelines. Never commit
credentials or record payloads containing sensitive data.

Pull requests use the [PR template](.github/pull_request_template.md). Describe the change, report validation results,
and note any compatibility or operational impact. GitHub inserts the template into the web form once it is on the
default branch; the author fills in the details. When asking Cursor to create a PR, the instructions in `AGENTS.md`
direct it to fill the template from the branch diff and observed check results.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
