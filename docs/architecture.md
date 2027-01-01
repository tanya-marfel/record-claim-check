# Architecture

This document gives a high-level view of `record-claim-check`: how its components fit together, how data and reloads
flow through the proxy, and where trust and extension boundaries sit. For exact behavioral rules and error codes,
see [docs/filter.md](filter.md) and [docs/adr](adr).

## Overview

`record-claim-check` is a Kroxylicious filter that offloads large Apache Kafka record values to Amazon S3 on produce and
restores them on fetch without changing producers or consumers.

Key architectural principles:

- **Per-topic, team-owned
  storage ([ADR 0008](adr/0008-team-owned-storage-mappings.md), [ADR 0009](adr/0009-assume-one-role-per-storage-mapping.md)):**
  Bucket, region, IAM role, key prefix, and threshold come from per-topic storage mappings rather than filter-wide
  settings.
- **Kubernetes-free core ([ADR 0010](adr/0010-pluggable-mapping-source-and-object-store.md)):** Mapping sources and
  object stores sit behind Kroxylicious plugin interfaces in `io.github.tm.claimcheck.spi`, so the core filter runs with
  or without Kubernetes.
- **Core invariants are fixed:** Envelope format, content-addressed key derivation, mapping validation, namespace topic
  ownership, fail-closed error codes, size/concurrency bounds, and the no-delete rule live in the core and cannot be
  overridden by plugins.
- **Non-blocking hot path ([ADR 0007](adr/0007-shared-nonblocking-object-store.md)):** Filter methods run on Netty event
  loops; mapping lookups read an immutable in-memory snapshot with zero I/O, and object store calls return
  `CompletionStage`.

## System Context and Data Flow

```mermaid
flowchart LR
    Producer["Kafka Producer"] --> ChainIn["Filter Chain (validation, encryption, claim-check)"]
    ChainIn -->|" Small values and KRC1 envelopes "| Broker["Kafka Broker"]
    ChainIn -->|" Offload (over thresholdBytes, or starts with KRC1) "| S3["Team S3 Buckets (per-mapping IAM role)"]
    Broker -->|" Records and KRC1 envelopes "| ChainOut["Filter Chain reverse (claim-check, decryption)"]
    S3 -->|" Restore and verify size + SHA-256 "| ChainOut
    ChainOut --> Consumer["Kafka Consumer"]
    Source["MappingSource Plugin (FileMappingSource or future K8s source)"] -->|" Load and reload "| Resolver["StorageResolver (immutable MappingSnapshot)"]
    Resolver -.->|" Lock-free snapshot read "| ChainIn
    Resolver -.->|" Lock-free snapshot read "| ChainOut
```

### Filter Chain Ordering

Kroxylicious runs requests through configured filters in list order and responses in reverse order. Place `claim-check`
**last**, after validation and encryption filters, so produce encrypts before offloading (buckets hold ciphertext, never
plaintext) and fetch restores ciphertext before decryption (see [Filter order](filter.md#filter-order)).

### Produce Path

1. When Produce v13+ provides a `topicId` without a topic name, resolve names asynchronously via
   `FilterContext.topicNames(...)` (failing closed with `REQUEST_TIMED_OUT` if lookup fails).
2. Resolve the topic against the current `MappingSnapshot` (`StorageResolver.resolveForProduce(topic)`):
    - `Unmapped` -> pass the batch through unchanged.
    - `Conflict` (two or more `active` mappings cover the topic) -> fail closed with `REQUEST_TIMED_OUT`.
    - `Found(mapping)` -> evaluate each non-control record value in the batch via `RecordStream`.
3. Leave keys, headers, timestamps, nulls/tombstones, empty values, values `<= thresholdBytes` that do not start with
   `KRC1`, control batches, transaction markers, compression, and idempotent/transactional producer fields unchanged
   ([ADR 0001](adr/0001-offload-record-values-only.md)).
4. Reject values `> maxValueBytes` with `MESSAGE_TOO_LARGE` before any upload.
5. For values strictly greater than the effective `thresholdBytes`, and for any value that starts with `KRC1`, compute
   SHA-256, derive object key
   `{keyPrefix}{topic}/{sha256hex}` ([ADR 0003](adr/0003-content-addressed-object-keys.md)), upload asynchronously via
   `ObjectStore` (dispatching completions back to `FilterDispatchExecutor`), and rewrite partitions with `RecordStream`
   replacing offloaded values with a `KRC1` binary envelope containing the mapping's storage ID
   ([ADR 0002](adr/0002-binary-claim-check-envelope.md)).
6. On any upload failure, or when the request's [time budget](#time-budget-and-concurrency) runs out before every upload
   has started, never forward the original value or an envelope: return a short-circuit `ProduceResponse`
   (`REQUEST_TIMED_OUT`) when `acks != 0`, or close the connection when `acks == 0`
   ([ADR 0004](adr/0004-fail-closed-on-storage-errors.md)).

Every produce failure in these steps rejects the whole request: partitions without an error of their own report
`REQUEST_TIMED_OUT`, and with `acks == 0` the connection is closed instead.

### Fetch Path

1. Inspect each non-control record value with a zero-copy `KRC1` magic prefix check followed by `EnvelopeCodec.decode`.
   Values that do not begin with `KRC1` pass through unchanged. This pass keeps only the envelope count and declared size
   of each batch, and inspects a partition no further than the first batch with a defect, or the first batch that would
   not fit even if the partition had the whole allowance of step 5.
2. Malformed envelopes or envelopes whose declared `originalSize > maxValueBytes` fail the affected partition with
   `CORRUPT_MESSAGE` before calling `ObjectStore.get`, if their batch is within the fetch limits (step 5).
3. When Fetch v13+ provides a `topicId` without a topic name, resolve names asynchronously via
   `FilterContext.topicNames(...)` (one call per response, for the partitions that would download if every partition
   before them succeeded; a failed lookup fails the partition with `UNKNOWN_SERVER_ERROR` once a batch of it is within
   the fetch limits, and a malformed or oversized envelope within them takes precedence).
4. Decode the envelopes of the admitted batches (step 5) again, so that references exist only for those, and resolve
   `(topic, storageId)` via `StorageResolver.resolveForFetch(topic, storageId)` (both `active` and `readOnly`
   mappings qualify):
    - `UnknownStorageId` -> partition error `UNKNOWN_SERVER_ERROR` (transient retry on Java consumer).
    - `TopicNotCovered` -> partition error `CORRUPT_MESSAGE` (prevents cross-topic reference
      substitution, [ADR 0006](adr/0006-resolve-references-within-configured-storage.md)).
    - `Found(mapping)` -> derive `{keyPrefix}{topic}/{sha256hex}` and download asynchronously via `ObjectStore`, passing
      the envelope's `originalSize` as the largest payload the store may accept.
5. Before downloading, and before an envelope of steps 2 and 4 fails its partition, `FetchAllowance` takes whole record batches until the response reaches `maxFetchRestoredBytes`
   or `maxFetchRestoredRecords`. Partitions waiting for a turn are taken first, then the
   others in response order. Each is cut before the first batch that does not fit, apart from the first batch with an
   envelope that the response takes, which is taken whatever its size. If a failure lets in a partition whose topic name
   was not looked up, that partition is cut before its first batch with an envelope instead. Partitions cut without any
   restored batch go first in the next response on the connection
   ([ADR 0012](adr/0012-bound-restored-data-per-fetch.md)).
6. Verify downloaded byte length and SHA-256 against the envelope before rewriting the partition via `RecordStream`;
   mismatches or missing objects (`NOT_FOUND`) fail the affected partition with `CORRUPT_MESSAGE`, while transient/auth
   store errors and an object larger than the envelope declares fail it with `UNKNOWN_SERVER_ERROR`.
7. When the response's [time budget](#time-budget-and-concurrency) runs out, cut each partition before its first batch
   that was not restored in full, without an error. The response's first batch, which is the first one that step 5
   takes and so can belong to a later partition of the response, fails its partition with `UNKNOWN_SERVER_ERROR`
   instead if nothing comes before it, because an empty result would hide a batch that never fits.
8. Clear the records of failed partitions. Shorten each cut partition to the batches before the cut, without an error.
   Unrelated partitions in the same fetch response may still succeed.

## Component Interactions

The system context above shows where the filter sits between Kafka and S3. The diagrams below open the filter up: which
classes call which, what the S3 object store owns, and what one record goes through from produce to fetch.

### Components

```mermaid
flowchart TB
    Factory["ClaimCheck<br/>FilterFactory"]
    Filter["ClaimCheckFilter<br/>ProduceOffloader, FetchRestorer"]
    Resolver["StorageResolver<br/>immutable MappingSnapshot"]
    ObjectStoreSpi["ObjectStore<br/>(spi)"]
    Helpers["EnvelopeCodec<br/>RecordValueRewriter"]
    Metrics["ClaimCheckMetrics<br/>Micrometer global registry"]
    MappingSourceSpi["MappingSource<br/>(spi)"]
    S3Impl["S3Store<br/>built-in S3ObjectStore plugin"]
    FileSource["FileMappingSource<br/>built-in, polls a YAML file"]
    Aws[("S3 buckets and STS")]
    Factory -->|" createFilter "| Filter
    Filter -->|" resolve topic<br/>(no I/O) "| Resolver
    Filter -->|" put, get "| ObjectStoreSpi
    Filter -->|" encode, decode,<br/>rewrite "| Helpers
    Filter -->|" count failures and cuts,<br/>time store calls "| Metrics
    Resolver -->|" load, watch "| MappingSourceSpi
    ObjectStoreSpi -.->|" implemented by "| S3Impl
    MappingSourceSpi -.->|" implemented by "| FileSource
    S3Impl -->|" AWS SDK v2 "| Aws
    classDef spi stroke-dasharray: 4 2
    class MappingSourceSpi, ObjectStoreSpi spi
```

Kroxylicious calls `initialize`, `createFilter`, and `close` on `ClaimCheck`. `initialize` looks up both plugins through
their factories, wraps the mapping source in a `StorageResolver`, and keeps the resolver and the object store as shared
resources; every filter that `createFilter` builds receives them, and `close` releases them. Dashed boxes are SPI
interfaces and dotted arrows lead to their built-in implementations. The filter core depends only on the interfaces, so
another mapping source or object store can be swapped in without touching the filter
([ADR 0010](adr/0010-pluggable-mapping-source-and-object-store.md)). `StorageResolver` is the only holder of mapping
state, and the produce and fetch paths read it without I/O.

### S3 Object Store Internals

```mermaid
flowchart TB
    Callers["ProduceOffloader<br/>FetchRestorer"] -->|" put, get "| Store["S3Store"]
    Store -->|" clientFor, credentialsFor "| Clients["S3Clients"]
    Store -->|" GetObject body "| Download["BoundedBytesTransformer<br/>BoundedDownload"]
    Store -->|" any failure "| Failures["S3Failures<br/>maps to ObjectStoreException.Reason,<br/>replaces the SDK cause"]
    Clients -->|" gets or builds by region "| Regions["Region cache<br/>BoundedResourceCache"]
    Regions -->|" holds "| Region

    subgraph Region["RegionResources: one per region, closed together"]
        S3Client["S3AsyncClient"]
        StsClient["StsClient"]
        ProviderCache["Provider cache<br/>BoundedResourceCache<br/>key: role, external id, topic session"]
        Provider["AsyncCredentialsProvider"]
        SdkProvider["StsAssumeRoleCredentialsProvider"]
        Redacting["RedactingStsClient<br/>redacts a failed AssumeRole<br/>before a refresh can log it"]
    end

    Clients -->|" gets or builds by session "| ProviderCache
    ProviderCache -->|" holds "| Provider
    Provider -->|" delegates to "| SdkProvider
    SdkProvider -->|" AssumeRole through "| Redacting
    Redacting -->|" delegates to "| StsClient
    Store -->|" resolveIdentity, before each call "| Provider
    CredentialsExecutor["Credentials executor<br/>small, bounded queue"]
    CleanupExecutor["Cleanup executor<br/>single thread, bounded queue"]
    ProxyIdentity["Proxy identity<br/>default credential chain,<br/>wrapped so no client can close it"]
    Provider -->|" resolves credentials on "| CredentialsExecutor
    Regions -.->|" closes evicted entries on "| CleanupExecutor
    ProviderCache -.->|" closes evicted entries on "| CleanupExecutor
    StsClient -->|" signs AssumeRole with "| ProxyIdentity
    Bucket[("Team S3 bucket")]
    AwsSts[("AWS STS")]
    Store -->|" request with the resolved identity "| S3Client
    S3Client -->|" PutObject, GetObject<br/>signed with the assumed role "| Bucket
    StsClient -->|" AssumeRole "| AwsSts
```

Dotted arrows are the cleanup path: evicted entries are closed on the cleanup executor. The proxy's own identity is used
only to call `sts:AssumeRole`; every bucket request is signed with the credentials of the role the mapping names,
attached per request, so a mapping that names another role adds a credentials provider rather than a connection pool.
Build, eviction, shutdown, and executor rules are
in [Concurrency, Reloading, and Lifecycle](#concurrency-reloading-and-lifecycle).

### One Record, Produce to Fetch

```mermaid
sequenceDiagram
    autonumber
    participant Client as Kafka client
    participant K as Broker
    participant F as ClaimCheckFilter
    participant R as StorageResolver
    participant S as S3Store
    participant A as AWS (S3 and STS)
    Note over Client, A: Produce
    Client ->> F: ProduceRequest
    F ->> R: resolveForProduce(topic)
    R -->> F: mapping (no I/O)
    Note over F: Value over thresholdBytes, or starts with KRC1?<br/>SHA-256, derive the object key
    F ->> S: put(target, key, bytes)
    Note over S: S3Clients supplies the region's client<br/>and the role's credentials,<br/>cached, built on first use
    S ->> A: PutObject (assumed-role credentials)
    alt upload fails
        A -->> S: error
        S -->> F: ObjectStoreException(reason)
        F -->> Client: REQUEST_TIMED_OUT (connection closed if acks is 0)
        Note over K, F: Nothing reaches the broker
    else upload succeeds
        A -->> S: 200
        S -->> F: done (on FilterDispatchExecutor)
        F ->> K: ProduceRequest with KRC1 envelope
        K -->> Client: ProduceResponse
    end

    Note over Client, A: Fetch, later
    K -->> F: FetchResponse with KRC1 envelope
    Note over F: Decode the envelope, check<br/>originalSize against maxValueBytes
    F ->> R: resolveForFetch(topic, storageId)
    R -->> F: mapping covering the topic
    F ->> S: get(target, key, originalSize)
    S ->> A: GetObject (cut off at originalSize)
    alt missing, oversized, or unavailable
        A -->> S: error
        S -->> F: ObjectStoreException(reason)
        F -->> Client: partition error, records cleared
        Note over Client, F: CORRUPT_MESSAGE if missing,<br/>UNKNOWN_SERVER_ERROR otherwise
    else restored
        A -->> S: bytes
        S -->> F: bytes
        Note over F: Verify length and SHA-256,<br/>rewrite the record value
        F -->> Client: FetchResponse with the original value
    end
```

`BoundedRun` moves up to 8 objects of one request or response at a time. On produce, the first failed upload stops
further ones from starting and fails the request. On fetch, a failed download fails only its own partition and skips
that partition's objects that have not started; the other partitions in the response are still restored. Either way, the
filter carries on only once every call it started has ended.

One fetch response restores a limited amount ([ADR 0012](adr/0012-bound-restored-data-per-fetch.md)). `FetchRestorer`
keeps, for its connection, the partitions that are waiting for a turn in `WaitingTurns`, which remembers a limited number
of absent ones. Until the batches are admitted, it keeps one count and declared size for each batch it inspected, at
most `maxFetchRestoredRecords` + 1 batches in a partition, and it keeps envelope references only for admitted batches.
Nothing limits the total across connections.

## Metrics

The filter publishes Micrometer meters on the global registry, which the proxy serves on its `/metrics` endpoint. Tags,
values, and what each meter counts are listed under [Metrics](filter.md#metrics).

| Meter                                           | Recorded by                                                |
|-------------------------------------------------|------------------------------------------------------------|
| `claim_check_produce_requests_failed_total`     | `ProduceOffloader`, when it builds the failure result      |
| `claim_check_fetch_partitions_failed_total`     | `FetchRestorer`, when it applies its partition plans       |
| `claim_check_fetch_partitions_cut_total`        | `FetchRestorer`, when it applies its partition plans       |
| `claim_check_fetch_downloads_timed_out_total`   | `FetchRestorer`, after the downloads of a response end     |
| `claim_check_store_call_duration_seconds`       | `MeteredObjectStore`, which wraps any `ObjectStore` plugin |
| `claim_check_credential_lookups_rejected_total` | `AsyncCredentialsProvider`, in the S3 object store         |

`ClaimCheckMetrics` owns the core meters. `FilterFactory.initialize` creates one and every filter instance shares it.
`S3Clients` owns the credential counters. All series are registered at startup, and Micrometer's meters are thread-safe,
so event loops, credential threads, and SDK threads record without further synchronization. Store calls are timed where
the store's stage completes, before the result returns to the filter's dispatch thread.

Every tag takes a value from a fixed set, so neither clients nor mappings can add series. Meter values describe traffic,
and the endpoint that serves them has no authentication, so it belongs inside the trusted network.

## Package Structure and Implementation Status

| Package                            | Responsibility                                                                                                                                                    | Status                                                                               |
|------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------|
| `io.github.tm.claimcheck.envelope` | Big-endian `KRC1` binary envelope encoding, decoding, and structural validation (zero Kafka or S3 dependencies)                                                   | Implemented and unit tested                                                          |
| `io.github.tm.claimcheck.spi`      | Kubernetes-free plugin contracts for external extensions, marked unstable                                                                                         | Implemented and unit tested                                                          |
| `io.github.tm.claimcheck.mapping`  | Mapping validation, glob matching, topic ownership, immutable snapshots, lock-free resolver, and YAML file plugin                                                 | Implemented and unit tested                                                          |
| `io.github.tm.claimcheck.store`    | Object store implementations behind `ObjectStoreFactory`, plus the AWS clients, assumed-role credentials, bounded streaming, and failure classification they need | Implemented; unit tested and round-tripped against a disposable LocalStack container |
| `io.github.tm.claimcheck`          | Kroxylicious filter factory, configuration, and non-blocking produce/fetch protocol filter                                                                        | Implemented; unit and in-VM Kafka integration tested                                 |
| `io.github.tm.claimcheck.loadtest` | Load generator of the [load test](guides/load-test.md), in the `loadTest` source set: not part of the plugin or the proxy image                                   | Implemented; tested in-VM and rehearsed against LocalStack, not run against AWS      |

### Key types

- **`io.github.tm.claimcheck.envelope`:** `ClaimCheckEnvelope`, `EnvelopeCodec`, `InvalidEnvelopeException`
- **`io.github.tm.claimcheck.spi`:** `MappingSourceFactory`, `MappingSource`, `MappingChangeListener`,
  `RawStorageMapping`, `MappingSourceException`, `ObjectStoreFactory`, `ObjectStore`, `StorageTarget`,
  `ObjectStoreException` (with `ObjectStoreException.Reason`)
- **`io.github.tm.claimcheck.mapping`:** `StorageMapping`, `MappingState`, `TopicMatcher`, `TopicOwnership`,
  `MappingSnapshot`, `ProduceResolution`, `FetchResolution`, `StorageResolver`, `FileMappingSource`,
  `FileMappingSourceConfig`
- **`io.github.tm.claimcheck.store`:**
    - `S3ObjectStore`, `S3ObjectStoreConfig`
    - package-private: `S3Store`, `S3ClientSupplier`, `S3Clients`, `SdkEndpointPolicy`, `ProxyIdentity`,
      `AsyncCredentialsProvider`, `RedactingStsClient`, `BoundedBytesTransformer`, `BoundedDownload`, `S3Failures`,
      `BoundedResourceCache`, `CredentialLookupMetrics`
    - public for the SDK to instantiate: `ProxyIdentityTransportGuard`
    - under `src/test` only: `InMemoryObjectStore`, `InMemoryObjectStoreConfig`
- **`io.github.tm.claimcheck`:** `ClaimCheck` (`FilterFactory`), `ClaimCheckConfig`, `ClaimCheckFilter`
  (`ProduceRequestFilter`, `FetchResponseFilter`), plus package-private `ProduceOffloader`, `FetchRestorer`,
  `RecordValueRewriter`, `ClaimCheckSupport`, `FetchAllowance`, `WaitingTurns`, `BoundedRun`, `Deadline`,
  `ClaimCheckMetrics`, `MeteredObjectStore`, and the public `FetchLimits`
- **`io.github.tm.claimcheck.loadtest`** (under `src/loadTest`): the public `LoadGenerator` entry point, and
  package-private scenarios for batch latency, lagging consumers, steady load, first use, and shutdown.
  `deploy/loadtest/loadtest.sh` runs it beside one broker and the proxy image in Docker Compose, against S3 or
  LocalStack. It drives the proxy only through Kafka and the management endpoint. A rehearsal with `S3_DELAY_MILLIS`
  set also runs the public `StoreDelayRelay` between the proxy and LocalStack, which holds back the answer to each
  request. It is not part of a run against S3.

## Plugin and Extension Architecture

External implementations plug into Kroxylicious via `java.util.ServiceLoader`, `@Plugin(configType = ...)`, and
`FilterFactoryContext.pluginInstance(...)` ([ADR 0010](adr/0010-pluggable-mapping-source-and-object-store.md)):

- **Factory + live handle separation:** Because Kroxylicious instantiates plugins via a no-arg constructor and binds
  configuration separately via `@PluginImplConfig`, both plugin interfaces (`MappingSourceFactory<C>` and
  `ObjectStoreFactory<C>`) are stateless and create configured, `AutoCloseable` live handles (`MappingSource` and
  `ObjectStore`). This avoids half-initialized state and keeps plugin config generics out of core filter code.
- **Unvalidated input at the mapping SPI boundary:** Any `MappingSource` delivers `RawStorageMapping` records verbatim.
  `MappingSnapshot.build` validates each entry individually into `StorageMapping`, enforces `TopicOwnership`, and
  rejects invalid, unauthorized, or duplicate-ID entries without blocking valid sibling mappings.
- **Fixed failure reasons at the object store SPI boundary:** `ObjectStore` implementations accept a resolved
  `StorageTarget` and object key, return `CompletionStage` without blocking, expose no delete operation
  ([ADR 0005](adr/0005-retain-objects-with-topic-retention.md)), and report failures exclusively via
  `ObjectStoreException` + `ObjectStoreException.Reason` so the filter core maps them to Kafka error codes
  ([ADR 0004](adr/0004-fail-closed-on-storage-errors.md)).
- **Caller-supplied download bound:** `ObjectStore.get(target, objectKey, maxBytes, timeout)` carries the envelope's declared
  `originalSize`. An implementation must apply it while the object is being received and must never buffer more, so an
  object larger than the record describes cannot exhaust proxy memory before the filter's length and digest check sees
  it. Exceeding the bound is `Reason.OTHER`, not `NOT_FOUND`: it is a problem with storage, not a record the consumer
  should be told is corrupt.
- **Caller-supplied timeout:** `put` and `get` take the time the filter will wait. An implementation must end the call
  within it and abandon the transfer, because the filter keeps no timer of its own and waits for every call it started.
- **Built-in and test plugins:** `FileMappingSource` is registered in
  `src/main/resources/META-INF/services/io.github.tm.claimcheck.spi.MappingSourceFactory`, parses YAML lists,
  multi-document streams, or Kubernetes `items:` lists, and watches for changes via bounded content polling (handling
  Kubernetes ConfigMap symlink swaps). `InMemoryObjectStore` lives exclusively in `src/test` (registered in
  `src/test/resources/META-INF/services/io.github.tm.claimcheck.spi.ObjectStoreFactory`) so test fault-injection hooks
  never ship in the production plugin JAR.

### Distribution

The plugin reaches the proxy as one directory, `classpath-plugins/claim-check/`, holding the plugin JAR and the
libraries the proxy does not supply. Every plugin shares the proxy's classpath, so a library the proxy already brings is
left out, and the Netty modules the AWS client needs beyond what the proxy supplies are bundled at the proxy's Netty
version ([ADR 0011](adr/0011-plugin-distribution-layout.md)). `./gradlew pluginZip` builds it and
`PluginDistributionTest` checks it. `deploy/docker` layers it onto the Kroxylicious 0.25.0 proxy image.
`./gradlew e2eImage` builds that image and checks that the AWS SDK in it loads `ProxyIdentityTransportGuard`
([deploy/README.md](../deploy/README.md#check-the-plaintext-guard-in-the-image)). In the kind
environment in `deploy/kind`, `./gradlew e2eKind` drives that real proxy with Java producers and consumers: round trips,
the threshold boundary, an unavailable store, a missing or altered object, untrusted references, and a mapping reload
([deploy/README.md](../deploy/README.md)). The task is not part of `check`. The cost of first use and of shutdown under
a CPU limit is not asserted there; [the measurement runbook](guides/measuring-accepted-risks.md) says how to capture it.

## Concurrency, Reloading, and Lifecycle

### Time budget and concurrency

Kroxylicious closes the connection when a filter's deferred work takes longer than 20 s. `Deadline` gives the store
calls of each produce request and fetch response 15 s between them, counted from when the filter receives the message,
so a topic name lookup counts too. `TopicNameLookup` leaves the names unresolved if they do not arrive in that time,
because the proxy's own limit on a lookup is the same 20 s. `BoundedRun` keeps up to 8 of those calls in flight. Each
call gets what is left as its timeout, and `S3Store` sets it as the SDK's call timeout and attempt timeout on that
request. The filter requires the dispatch executor, and steps start and complete on its thread, so none of these
classes synchronizes. The budget and the concurrency are fixed
([ADR 0012](adr/0012-bound-restored-data-per-fetch.md)).

### Startup

`FilterFactory.initialize` creates the shared components (`StorageResolver`, `ObjectStore`, caches).
`StorageResolver` runs `MappingSource.load()` synchronously, so a missing or unparseable mapping source fails proxy
startup. If initialization fails at any stage, the source is closed immediately. `S3ObjectStoreConfig` validates
`endpointOverride` while the proxy parses its configuration, so a malformed endpoint, or a plaintext one that is not
allowed, fails startup rather than the first produce. `S3Clients` then checks the endpoints that the AWS SDK resolves
from its own settings while `initialize` creates the store: it builds one S3 and one STS client, sends nothing, and
closes them. If the check fails, the proxy identity is closed too.

### S3 clients and credentials

`S3Clients` holds one entry per region in a `BoundedResourceCache`. Each entry owns the region's `S3AsyncClient`, its
`StsClient`, and one assumed-role credentials provider per role, external ID, and `claim-check-{topic}` session name.
They are grouped because a provider refreshes through the STS client it was built from, so neither may be evicted
without the other.

- **Per-request signing.** Credentials are attached to each request rather than to a client, so another mapping does not
  add a connection pool.
- **Shared proxy identity.** `ProxyIdentity` wraps it before it reaches a client builder and is not closeable, because
  closing an SDK client closes every closeable value in its configuration.
- **First use.** The first use of a region or topic builds its client or provider on the calling thread, which starts an
  HTTP client. The build runs outside the cache's lock, so only requests for the same key wait, and they share it. Once
  it succeeds, every later request is a cache hit. A filter thread can block here
  ([accepted risk](#event-loop-stalls)) and when the cleanup executor rejects the close of an evicted entry
  ([accepted risk](#client-eviction-and-shutdown)).
- **Cache bound.** A cache holds at most its capacity, counting keys still being built. A key being built is never
  evicted. When every slot is being built, a new key is refused retriably.
- **Call limits.** Each STS call is limited to 30 s in total and 10 s per attempt. Each S3 call, and each of its
  attempts, is limited to what is left of the caller's timeout, so one slow transfer can use all of it and a stalled
  attempt is not retried within it. Both allow 3 attempts.
- **Transport.** `SdkEndpointPolicy` reads the endpoint that the SDK resolved for each client and keeps no client with
  a plaintext one unless `allowPlaintextEndpoint` is set. Every client is given the shared AWS files as the startup
  check read them, so editing them cannot give a new region an endpoint that was not checked, or make it evict another
  region only to be refused. A system property changed inside the running proxy still can: the new client is refused
  when it is built, after a full cache has already evicted a region to make room.
- **Credential chain.** The default credential chain builds its own clients on first use and does not expose them.
  `ProxyIdentityTransportGuard`, an SDK global `ExecutionInterceptor`, applies the same rule to each request at send
  time, and only on a thread that is resolving the proxy identity. The chain keeps the clients it built, so
  `ProxyIdentity` replaces a chain that had a request refused once the 30 s have passed, and closes the old one when no
  resolution is using it.

### Credential resolution

The SDK's assume-role provider blocks the thread that resolves or refreshes it, so resolution stays off Netty event
loops.

- First and stale resolutions run on a small dedicated credentials executor. Background prefetch runs on the SDK's own
  refresh thread.
- Store calls for the same role and topic share a resolution that is under way. A message therefore takes one of the
  executor's 4 threads per role and topic, however many of its values are in flight. Messages for more than 4 topics
  that all wait for STS can still hold up the others.
- A shared resolution accepts at most 256 waiting calls (`AsyncCredentialsProvider.DEFAULT_MAX_WAITERS`). A further
  call fails retriably (`THROTTLED_OR_UNAVAILABLE`) at once.
- Attaching an unresolved provider to a request is not enough: the SDK joins the identity future on the calling thread
  before the request reaches its timed asynchronous pipeline. `S3Store` therefore resolves the identity first and hands
  the client a resolved one.
- That wait is bounded at 10 s, or the caller's timeout if that is shorter, because the SDK's call timeout starts later
  and does not cover it. The operation then fails retriably.

### Downloads

`BoundedBytesTransformer` collects a `GetObject` body and completes its future only when the body has arrived.
`AsyncResponseTransformer.toPublisher()` would complete it at the response headers, which stops the call timeouts before
the transfer and lets a trickling body hold a fetch open. If the SDK abandons the call, the transformer cancels the
subscription so nothing goes on buffering.

### Executors and eviction

The credentials and cleanup executors have bounded queues.

- A rejected credential resolution fails retriably (`THROTTLED_OR_UNAVAILABLE`) instead of queueing.
- An evicted entry is closed on the cleanup executor, because tearing down a connection pool blocks. A rejected cleanup
  closes on the calling thread instead of leaking the resource.
- Closing a credentials provider fails the resolution still outstanding on it. The credentials executor is stopped with
  `shutdownNow`, which would otherwise leave its produce or fetch waiting forever
  ([ADR 0004](adr/0004-fail-closed-on-storage-errors.md)).

### Mapping reload

`MappingSource.watch(...)` runs on a background daemon thread and delivers updates through `MappingChangeListener`. The
built-in file source polls every 5 s. `StorageResolver` builds a new immutable `MappingSnapshot` off the filter thread
and swaps it into an `AtomicReference`. If a reload fails, the previous snapshot stays active and the error is logged.

A reload does not invalidate the object store's caches. A removed or re-pointed mapping leaves its client and provider
cached, and the provider keeps refreshing its STS session, until eviction or shutdown. Nothing uses those credentials,
but the refreshes still appear in CloudTrail. Invalidation would need a notification across the object-store plugin
boundary, which [ADR 0010](adr/0010-pluggable-mapping-source-and-object-store.md) does not define.

### Shutdown

`FilterFactory.close` closes the `StorageResolver`, which closes the `MappingSource` and stops its watcher, and then the
`ObjectStore`. The store:

1. closes the providers, STS client, and S3 client of each cached region on the calling thread,
2. waits up to 5 s for the cleanup executor to close evicted entries,
3. stops the credentials executor and waits up to 5 s for it, and
4. closes the proxy identity it created.

Closing the identity last does not guarantee that every client that signed with it is closed. When a wait times out, the
store logs a warning and continues, so evicted entries may still be closing. A credential resolution that reaches the
closed identity after that is refused. A region still being built is closed only
when its build finishes, which can be after `close` returns.

An operation still in flight over an evicted or closed client fails retriably rather than returning wrong data.

## Accepted Risks Requiring Deployment Review

Two risks in the S3 store are accepted rather than closed, and the test suites cannot establish their production impact.
The unit tests use fakes. The integration tests run an in-VM broker and a disposable LocalStack container over loopback.
None of them reproduces a production proxy's CPU limit, event-loop load, network path to AWS, or number of regions,
roles, and topics, so they show that the logic is correct and not what these risks cost. A person who knows the
deployment must review each one before the proxy takes production traffic. This repository neither records that review
nor can make it.

### Event-loop stalls

- **Accepted:** the first use of a region, or of a role and topic within a region, builds its clients and credentials
  provider on the thread that asked, which is a Netty event loop. No timeout or cap applies to the build. That request
  waits for it, and so does any request for the same key that arrives meanwhile; requests for other keys do not.
- **Failed builds:** a build that fails is not cached, so each later request for that key builds again, on the thread
  that asked, until one succeeds. No backoff applies. Startup checks the same endpoint settings, so a refused endpoint
  repeats this way only if a system property changes inside the running proxy.
- **What the evidence is:** single samples from one idle developer machine with a warm page cache. Building the clients
  took roughly 240 ms for the first region in a JVM and 1.3–2.2 ms for each later one, a credentials provider under 1 ms
  after the first, and a warm lookup about 0.02 ms. The first region paid the SDK's one-time class loading. The samples
  were taken before startup built an S3 and an STS client to check endpoints, which may move part of that cost to
  startup; this has not been measured again. They show the shape of the stall and bound nothing: a CPU limit, a cold page
  cache, or a busy event loop can make it slower.
- **The reviewer decides:** whether a stall of that kind is tolerable on this deployment's event loops, or whether the
  clients must be built off the filter thread or before the proxy takes traffic. Evidence to gather: first-use build
  time under the production CPU limit after a cold start, how many distinct regions and topics are first used at once
  after a restart, and how long the event loops are blocked during that
  window. [The measurement runbook](guides/measuring-accepted-risks.md) gives the procedure.

### Client eviction and shutdown

- **Accepted, eviction:** a cache evicts beyond 32 regions or 512 credentials providers per region, both fixed in code.
  An evicted entry is closed on a single cleanup thread with a queue of 128. A close the executor rejects runs on the
  thread that evicted, so an event loop then pays the whole close. An operation in flight over an evicted client fails
  retriably rather than returning wrong data, and a key used again after eviction is a first use again, so it pays the
  build stall above.
- **Accepted, shutdown:** `FilterFactory.close` closes each region's providers, STS client, and S3 client on the calling
  thread with no bound, then waits up to 5 s for each of the two executors. If a wait times out, shutdown continues and
  closes the proxy identity while cleanups may still be running. Operations still in flight fail retriably.
- **What the evidence is:** closing a client with a download in flight took about 2.3 s on one developer machine. The
  tests exercise eviction and close with small capacities and loopback connections. They do not show how often a real
  deployment evicts, how long a close takes over a real connection pool, or how clients behave when a restart fails
  their in-flight requests.
- **The reviewer decides:** whether the fixed capacities cover the deployment's regions and topics, since a working set
  above them keeps rebuilding clients; whether the pod's termination grace period covers the unbounded closes plus two 5
  s waits; and whether every producer and consumer tolerates retriable failures during a
  restart. [ADR 0004](adr/0004-fail-closed-on-storage-errors.md) verified that only for the Java producer and consumer.

## Security and Trust Boundaries

- **Untrusted input validation:** Record envelopes, mapping files, and configuration are treated as untrusted.
  `FileMappingSource` enforces regular files (`Files.isRegularFile`, blocking FIFOs/devices), a 4 MiB file cap, and
  hardened SnakeYAML `LoaderOptions` (disallowing duplicate keys, recursive keys, and excessive aliases).
  `StorageMapping` validates storage IDs, topic patterns, S3 bucket rules, known regional AWS regions,
  `arn:aws:iam::{12-digit}:role/{path/name}` ARNs, STS external IDs, and UTF-8 byte-bounded `keyPrefix` values (<= 512
  UTF-8 bytes to keep derived S3 keys within AWS's 1,024-byte limit).
- **Ownership and isolation:** `TopicMatcher.covers` uses fail-closed NFA glob containment to ensure a namespace can
  only register topics and glob patterns strictly covered by its configured `TopicOwnership` rules. Duplicate storage
  IDs are rejected across all conflicting entries. Fetch rejects any storage ID whose mapping does not cover the topic
  being read.
- **Least-privilege IAM and retention:** The proxy identity holds only `sts:AssumeRole` and never accesses team buckets
  directly ([ADR 0009](adr/0009-assume-one-role-per-storage-mapping.md)). Each S3 call assumes the mapping's role, sends
  the `roleArn` account ID as expected bucket owner, and must use TLS with certificate verification in production.
  `S3ObjectStoreConfig` rejects a plaintext `endpointOverride`, and `SdkEndpointPolicy` rejects a plaintext S3 or STS endpoint
  that the AWS SDK takes from its environment, system properties, or shared configuration file. Both fail proxy startup
  unless `allowPlaintextEndpoint` is set for local testing
  ([Credentials and transport](filter.md#credentials-and-transport)). The filter never deletes S3 objects; bucket
  lifecycle expiration covers topic retention ([ADR 0005](adr/0005-retain-objects-with-topic-retention.md)).
- **Data redaction:** The filter's own logs, `toString()` methods, and exception chains omit payloads, full object
  keys, URLs, credentials, `externalId`, configured file paths, and raw YAML snippets.
    - **AWS SDK failures** are never attached to a reported `ObjectStoreException`, because SDK messages quote what the
      SDK was given. `S3Failures` replaces the failure with a cause naming its chain of exception types, HTTP status,
      service error code, and request id, and keeps the original stack trace. Service-supplied fields are rendered only
      when they are short plain tokens, because they arrive over the network.
    - **`sts:AssumeRole` failures** are redacted where they are thrown rather than where a request reports them. The SDK
      refreshes assumed-role credentials on a background task and logs whatever escapes that task at WARN, before this
      store sees it, and an STS denial names both the proxy identity and the role it tried to assume.
      `RedactingStsClient` wraps the region's `StsClient`, so the background refresh and the blocking resolve alike see a
      failure that carries the classified reason and the redacted summary and none of the text the call was given.
    - **The resolved identity** handed to each request renders as a fixed name for the same reason: the SDK's own
      `AwsSessionCredentials.toString()` carries the access key id and the account id, and the attached provider reaches
      SDK logs and failure messages.

## Related Documents

- [Filter behavior reference](filter.md)
- [Filter implementation rules](implementation-rules.md)
- [Set up claim check for a team's topics](guides/set-up-claim-check.md)
- [How the load tests are designed](load-testing.md) and [load test reference](load-test-reference.md)
- [Load test against S3](guides/load-test.md)
- [Technology stack and dependencies](tech-stack.md)
- [Architecture Decision Records (0001-0012)](adr)
- [Binary arithmetic guide for the envelope codec](guides/binary-arithmetic.md)
