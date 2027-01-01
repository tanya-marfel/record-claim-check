# record-claim-check

A claim check filter for Apache Kafka® built with Kroxylicious. The filter stores large record values in object storage
(target: Amazon S3) and passes compact binary references through Kafka, then restores the original values before
delivering records to consumers.

## Status

The filter is implemented and tested. Production use needs the review and measurements listed below.

| Area | What exists |
| --- | --- |
| Filter | Offload on produce and restore on fetch, with size and SHA-256 verification and fail-closed errors |
| Storage | Per-topic storage mappings from a reloadable YAML file, and a non-blocking S3 store that assumes each mapping's role |
| Plugins | `MappingSource` and `ObjectStore` interfaces for other implementations |
| Metrics | On the proxy's `/metrics`: `claim_check_produce_requests_failed_total`, `claim_check_fetch_partitions_failed_total`, `claim_check_fetch_partitions_cut_total`, `claim_check_fetch_downloads_timed_out_total`, `claim_check_store_call_duration_seconds`, and `claim_check_credential_lookups_rejected_total` ([reference](docs/filter.md#metrics)) |
| Packaging | A plugin zip, a proxy image, and a local kind environment |
| Tests | Unit tests, an in-VM Kafka broker, a LocalStack container, a check of the proxy image, and end-to-end scenarios in kind |

Before production traffic:

- **Review the accepted risks for your deployment.** Building AWS clients can stall an event loop, and evicting or
  closing them has a cost. See
  [Accepted Risks Requiring Deployment Review](docs/architecture.md#accepted-risks-requiring-deployment-review).
- **Measure start-up and shutdown cost.** No test asserts it. Use the
  [measurement runbook](docs/guides/measuring-accepted-risks.md).
- **Load test against S3.** It has not been done. The [load test runbook](docs/guides/load-test.md) measures heap,
  latency, and failures, and says what results call for more work.

Not done yet:

- A bound on in-flight work across connections.
- Building AWS clients off the filter thread.
- Invalidating cached clients and credentials when a mapping reload no longer names them.

## Documentation

| To | Read |
| --- | --- |
| Set up claim check for a team's topics | [Setup guide](docs/guides/set-up-claim-check.md) |
| Look up fields, defaults, and error codes | [Filter reference](docs/filter.md) |
| Run it locally | [Proxy image and kind environment](deploy/README.md) |
| Load test it against S3 | [Load test runbook](docs/guides/load-test.md) |
| Understand and interpret the load tests | [Load test design](docs/load-testing.md) and [reference](docs/load-test-reference.md) |
| Understand the design | [Architecture](docs/architecture.md) and [decision records](docs/adr) |
| Change the filter's code | [Implementation rules](docs/implementation-rules.md) |
| See libraries and versions | [Tech stack](docs/tech-stack.md) |

## Behavior

The filter runs in a Kroxylicious proxy between Kafka clients and brokers:

1. On produce, store a record value strictly larger than the topic's threshold in the bucket its team registered (keyed
   by `{keyPrefix}{topic}/{sha256hex}`), and replace it with a `KRC1` binary envelope. A value that already starts with
   `KRC1` is stored the same way at any size, so that it is not mistaken for an envelope on fetch.
2. Write the record containing that envelope to Kafka. Keys, headers, timestamps, tombstones, empty values, control
   batches, compression, and producer fields stay on the record.
3. On fetch, retrieve the object from storage, verify its size and SHA-256 against the envelope, and replace the
   envelope with the original value before returning the record to the consumer. One fetch response restores a
   [limited amount](docs/filter.md#fetch-limits) in a [limited time](docs/filter.md#time-limit), and the consumer fetches
   the rest next.

Producers and consumers connect through the proxy without changes to application code or serializers. A client that
reads the broker directly sees `KRC1` envelopes.

Teams own topics. A team that expects large payloads registers a storage mapping for its topics: a bucket and the IAM
role the proxy assumes to reach it. Topics without an active mapping are not offloaded, and topics with small messages
do not need the proxy.

If an upload fails, the produce request fails and nothing in it reaches the broker. If a download fails, only the
affected partition of the fetch fails. The filter never deletes objects, so the bucket's lifecycle expiration must cover
topic retention.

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
see [deploy/README.md](deploy/README.md). With Docker running, this builds the image and checks in it that the proxy
sends no plaintext request for its own identity
([details](deploy/README.md#check-the-plaintext-guard-in-the-image)):

```sh
./gradlew e2eImage
```

`./gradlew check` runs the unit test suites, the in-VM KRaft Kafka integration tests using the test-only
`InMemoryObjectStore`, the checks of the plugin distribution, and tests of the `deploy/` scripts against stand-in
commands. External Kafka brokers, S3 buckets, and AWS credentials are never required. The end-to-end scenarios are not
part of `check`; see [deploy/README.md](deploy/README.md#end-to-end-scenarios).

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
Actions, which executes `./gradlew check` and, in a second job, `./gradlew e2eImage` on `ubuntu-latest` with Temurin
JDK 21. Neither requires a Kafka broker, S3 bucket, or AWS credentials; the GitHub runner provides Docker, so the
LocalStack store test runs in `check` as well. When a job fails, its Gradle test reports are uploaded to the run as a
`test-reports` or `proxy-image-test-reports` artifact.

See [AGENTS.md](AGENTS.md) for repository conventions, testing requirements, and security guidelines. Never commit
credentials or record payloads containing sensitive data.

Pull requests use the [PR template](.github/pull_request_template.md). Describe the change, report validation results,
and note any compatibility or operational impact. GitHub inserts the template into the web form; the author fills in the
details. Coding agents follow [AGENTS.md](AGENTS.md), which directs them to fill the template from the branch diff and
observed check results.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
