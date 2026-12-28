# Copilot Code Review Instructions

Review every pull request against **both** engineering best practices **and** the repository's documented requirements.

## 1. Requirements and ADR Conformance (Highest Priority)

The authoritative specification is `docs/filter.md` and `docs/implementation-rules.md` together with `docs/adr/0001` through `docs/adr/0011` and `AGENTS.md`. When flagging a requirement mismatch, cite the specific document or ADR and state the gap between required and implemented behavior.

Check changed code against these non-negotiable requirements:

- **Value-only offloading (`docs/filter.md`, ADR 0001):** Offload only values strictly greater than the effective `thresholdBytes` (`value.length > thresholdBytes`, not `>=`). The one exception is a value that starts with `KRC1` on a topic with an `active` mapping, which is offloaded at any size. Other values equal to the threshold, empty values, null values/tombstones, record keys, headers, timestamps, control batches, transaction markers, batch membership, compression type, and idempotent/transactional producer fields must remain unchanged. Batch rewrites must use `RecordStream` and never flatten batches. Values exceeding `maxValueBytes` on a topic with an `active` mapping must fail produce with `MESSAGE_TOO_LARGE` (unmapped topics pass through, ADR 0008); per-mapping thresholds cannot raise `maxValueBytes`.
- **Binary envelope and verification (`docs/filter.md`, ADR 0002):** Big-endian `KRC1` (4B) + version `1` (1B) + non-negative original size (8B) + SHA-256 (32B) + unsigned storage ID length (1B, `1..253`) + UTF-8 storage ID (`[a-z0-9.-]`). Values not starting with `KRC1` pass through unchanged. Never allocate a buffer from the declared size before verifying bounds (`maxValueBytes` / remaining bytes), and always verify downloaded object size and SHA-256 before returning bytes.
- **Key derivation and storage boundaries (`docs/filter.md`, ADR 0003, ADR 0006):** Derive object keys strictly as `{keyPrefix}{topic}/{sha256hex}` from the resolved mapping; never trust a record-supplied object key, bucket, endpoint, or URL. On fetch, the storage ID must resolve to a mapping (`active` or `readOnly`) covering the topic being read.
- **Fail-closed error handling (`docs/filter.md`, ADR 0004):**
  - Failed uploads must never forward the original value or an envelope. Return a short-circuit `ProduceResponse` when `acks != 0`; close the connection when `acks == 0`.
  - Failed downloads must never return an envelope or partial restore. Set the error on the affected partition and clear its records without failing other partitions in the same fetch.
  - Produce error codes: `REQUEST_TIMED_OUT` (store unavailable/timeout/throttled/access denied, or conflicting `active` mappings) and `MESSAGE_TOO_LARGE` (value > `maxValueBytes`).
  - Fetch error codes: `UNKNOWN_SERVER_ERROR` (store unavailable/timeout/throttled/access denied, unknown storage ID, unresolvable topic ID, or object larger than the envelope declares) and `CORRUPT_MESSAGE` (malformed envelope, declared size over `maxValueBytes`, shorter object or digest mismatch, missing object 404, or storage ID not covering the topic).
  - Never use `KAFKA_STORAGE_ERROR`, and never use `INVALID_RECORD` or `REQUEST_TIMED_OUT` on fetch. Do not complete filter stages exceptionally unless the message cannot be rewritten.
- **No object deletion (ADR 0005):** The filter and object stores must never delete offloaded objects.
- **Non-blocking I/O and resource lifecycle (ADR 0007):** Filter methods execute on Netty event loops and must not block, except for the accepted first-use build of a region's client or a topic's credentials provider, and the inline close of an evicted resource when the cleanup executor rejects it; store I/O must return `CompletionStage`. Shared clients, stores, and credentials providers must be cached with size bounds and closed on eviction and from `FilterFactory.close`.
- **Storage mappings, ownership, IAM, and SPI boundaries (`docs/filter.md`, ADR 0008, ADR 0009, ADR 0010):**
  - Validate every mapping (`namespace`, storage ID, non-empty `topics`, S3 `bucketName`, known AWS `region`, `arn:aws:iam::{12-digit account}:role/{path/name}`, `externalId`, `keyPrefix`, positive `thresholdBytes`, `state`).
  - Reject invalid, unauthorized, or conflicting-ID mappings per entry without blocking valid mappings. Fail startup on an unreadable/unparseable mapping source; keep the last good snapshot on reload failure. Filter hot paths must read only an immutable in-memory snapshot with no I/O.
  - Unmapped topics pass through on produce; `readOnly` mappings are fetch-only; two `active` mappings covering one topic must conflict on produce (never guess).
  - S3 operations must assume the mapping's role (never fall back to the proxy's own identity), pass the `roleArn` account ID as expected bucket owner, and set STS session name to cleaned `claim-check-{topic}` (<= 64 chars).
  - Keep `io.github.tm.claimcheck.spi` small and Kubernetes-free. Plugins must not override core invariants (envelope, key derivation, ownership, validation, error codes, bounds, or no-delete).

## 2. Security and Data Handling

- Flag any hardcoded credentials, real AWS account IDs, tokens, or signed URLs in code, config, tests, or fixtures.
- Flag logs, exception messages, or `toString()` implementations that expose record payloads, full object keys, URLs, credentials, authorization headers, `externalId`, or plugin config values.
- Require explicit bounds on file sizes, download/upload buffers, concurrency, caches, timeouts, and retries, and safe parsing/matching (no unsafe deserialization, path traversal, or regex backtracking DoS).
- Production S3 paths must require TLS with certificate verification; HTTP `endpointOverride` must remain test/development-only.

## 3. Java 21, Kroxylicious, and Build Best Practices

- Target Java 21; enforce immutability and defensive copies for mutable fields (arrays, lists, maps) in records and snapshots, and verify thread safety on concurrent hot paths.
- Ensure resources (watchers, executors, clients, credentials providers) are always closed cleanly, including on partial initialization failures.
- Keep dependencies declared in `build.gradle.kts` and coordinates/versions in `gradle/libs.versions.toml`, aligned with the Kroxylicious and AWS SDK BOMs.
- Flag PRs that change packages, components, data flow, plugin/SPI boundaries, concurrency/lifecycle, security boundaries, or implementation status without updating `docs/architecture.md`, or that change the Java/Gradle toolchain, dependencies, scopes, testing stack, or deployment targets without updating `docs/tech-stack.md`.

## 4. Test Quality and Review Focus

- Verify new behavior and bug fixes include deterministic JUnit Jupiter tests covering observable behavior, threshold/length boundaries, nulls/tombstones/empty values, invalid/untrusted input, security rejections, and failure/reload paths without real AWS credentials or external networks.
- Flag disabled tests, weakened assertions, or tests that merely mirror private implementation logic.
- Focus review comments on requirement/ADR mismatches, fail-open bugs, security issues, blocking/concurrency defects, resource leaks, and missing edge-case tests rather than minor stylistic nitpicks.
