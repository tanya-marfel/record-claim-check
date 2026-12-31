# Claim-check filter

This document is the reference for the filter's behavior. Tests are written against it. To set the filter up, follow [Set up claim check for a team's topics](guides/set-up-claim-check.md). To change its code, also read the [implementation rules](implementation-rules.md).

The filter runs inside a Kroxylicious proxy. Producers and consumers keep their existing clients and serializers. A client that reads the broker directly sees envelopes, not the original values.

Teams own topics. A team that expects large payloads on a topic registers a storage mapping for it: a bucket and the role the proxy assumes to reach it. Topics whose messages stay small do not need the proxy.

## Storage mappings

A storage mapping tells the proxy where the large values of a topic go and which role to use. It is written as a `StorageMapping` resource that names the namespace of the owning team. No custom resource definition or controller ships, so nothing reads these resources from a Kubernetes cluster. The only mapping source today is the built-in [file source](#mapping-file): to register a mapping, add it to the file that the proxy reads. The filter trusts the namespace that its mapping source reports, so write access to the source must be restricted. The file source takes the namespace from the file.

```yaml
apiVersion: claimcheck.example.com/v1alpha1   # placeholder group and version
kind: StorageMapping
metadata:
  name: orders-large-payloads
  namespace: team-orders
spec:
  topics: [ "orders.large" ]
  bucketName: example-claim-checks-orders
  region: eu-west-1
  roleArn: arn:aws:iam::111122223333:role/claim-check/orders
  externalId: example-external-id-change-me
  keyPrefix: claim-checks/
  thresholdBytes: 1048576
  state: active
```

### Mapping fields

| Field | Required | Default | Value |
| --- | --- | --- | --- |
| `metadata.name` | yes | | The storage ID written into envelopes: 1 to 253 lowercase letters, digits, `-`, and `.` |
| `metadata.namespace` | yes | | The owning namespace |
| `spec.topics` | yes | | One or more topic names or glob patterns |
| `spec.bucketName` | yes | | A valid S3 bucket name |
| `spec.region` | yes | | An AWS region known to the SDK |
| `spec.roleArn` | yes | | `arn:aws:iam::{12-digit account}:role/{path and name}` |
| `spec.externalId` | no | | Sent when assuming the role: 2 to 1224 letters, digits, and `_+=,.@:/-`. The platform should require it |
| `spec.keyPrefix` | no | empty | Prefix of every object key: at most 512 UTF-8 bytes, with no leading `/`, `..`, `\`, whitespace, or control characters |
| `spec.thresholdBytes` | no | filter-wide value | Positive. Values strictly larger than this are offloaded |
| `spec.state` | no | `active` | `active` or `readOnly` |

A topic pattern has at most 249 characters: letters, digits, `.`, `_`, `-`, `*` (any run of characters, including none), and `?` (exactly one character). The entries `.` and `..` are not allowed.

### Which mapping applies

- New uploads use the `active` mapping that covers the topic. At most one may cover it. If two do, produce to that topic fails until the conflict is removed.
- A `readOnly` mapping only restores records written earlier.
- A topic with no `active` mapping is not offloaded. Produce passes it through unchanged.
- A namespace may register only topics it owns. It may register a pattern only if one of its `topicOwnership` patterns matches every topic the pattern matches.

### Rejected mappings

A rejected mapping is ignored and reported, and the other mappings still load. A mapping is rejected when:

- a field breaks the rules above,
- its namespace does not own one of its topics, or
- its storage ID is used by another otherwise valid mapping, in any namespace. All mappings that share the ID are rejected.

### Changing a mapping

- To move a topic to another bucket, add a new `active` mapping and mark the old one `readOnly`.
- Do not change `bucketName`, `region`, `roleArn`, or `keyPrefix` of a mapping that has been used. Create a new mapping instead.
- Do not delete a mapping, its bucket, or its role while records that reference it are within topic retention.

### Mapping source

The filter reads mappings through a `MappingSource` plugin ([ADR 0010](adr/0010-pluggable-mapping-source-and-object-store.md)). A source that reads Kubernetes resources, or a controller that writes the file, can replace the built-in one without changing the filter, which has no Kubernetes dependency. The rules above apply to every source.

The proxy keeps an immutable snapshot of the mappings and swaps it atomically on reload. Filter methods read only the snapshot. If the source cannot be read at startup, the proxy fails to start. If a reload fails, the proxy keeps the last good snapshot and reports the failure.

### Mapping file

The built-in `FileMappingSource` reads a mounted YAML file:

- The file holds a list of resources, a stream of YAML documents, or a Kubernetes-style object with an `items` list, such as a `StorageMappingList`. The wrapper's own `kind` is not checked.
- It must be a regular file of at most 4 MiB.
- The source reads it every 5 seconds and reloads when the content changes.

The whole file is rejected, not single entries, when it cannot be parsed:

- malformed YAML or duplicate keys
- an entry whose `kind` is present and is not `StorageMapping`
- a field of the wrong type, such as a quoted `thresholdBytes`

## What is offloaded

On produce, a record value larger than the mapping's `thresholdBytes` is uploaded to the mapping's bucket and replaced with an envelope. The default threshold is 1 MiB (`1048576`). A value of exactly `thresholdBytes` stays in the record.

On a topic with an `active` mapping, a value that starts with `KRC1` is uploaded whatever its size, because fetch would read it as an [envelope](#envelope). The consumer gets the value back byte for byte. This includes a real envelope: a tool that copies envelopes read from the broker back through the proxy stores each one as an ordinary value, and its consumers receive the envelope bytes, not the value they reference.

On a topic with an `active` mapping, a value larger than `maxValueBytes` fails the produce. On other topics the limit does not apply, and the broker applies its own ([ADR 0008](adr/0008-team-owned-storage-mappings.md)).

These stay in the Kafka record:

- The record key
- Headers
- The timestamp
- A null value, including a tombstone
- An empty value
- Control batches and transaction markers
- Idempotent and transactional batch fields: producer id, producer epoch, base sequence, and the compression type

The filter does not offload record keys. It does not rewrite APIs other than produce requests and fetch responses. It does not touch topics that have no mapping.

## Envelope

An offloaded value is a big-endian buffer:

| Offset | Field | Size |
| --- | --- | --- |
| 0 | Magic `KRC1` | 4 |
| 4 | Version `1` | 1 |
| 5 | Original value size | 8 |
| 13 | SHA-256 of the original value | 32 |
| 45 | Storage ID length, unsigned | 1 |
| 46 | Storage ID, UTF-8 | ID length |

The storage ID is 1 to 253 characters: lowercase letters, digits, `-`, and `.`. It names a storage mapping. The bucket, region, role, and key prefix are not stored in the envelope, and neither is the object key. The proxy derives them from the mapping.

A value that does not start with `KRC1` is a normal record. On fetch it is returned unchanged. Fetch reads every value that does start with `KRC1` as an envelope, on every topic. Produce offloads such a value only on a topic with an `active` mapping. On an unmapped topic, on a topic with only a `readOnly` mapping, and for writes made directly to the broker, it reaches the log unchanged. A value that starts with `KRC1` but has a bad version, a truncated header, a negative size, a storage ID length of 0 or one that does not match the remaining bytes, or an invalid storage ID fails the fetch. So does a digest or size that does not match the downloaded object.

## Object keys

The object key is `{keyPrefix}{topic}/{sha256hex}`. `{sha256hex}` is the lowercase hex SHA-256 of the original value. `keyPrefix` comes from the mapping and defaults to empty.

A produce retry of the same bytes overwrites the same object. Identical values on one topic share one object.

The proxy derives the key. A record never supplies one. On fetch the storage ID must name a mapping that covers the topic being read, whether `active` or `readOnly`. Any bucket, endpoint, or URL in a record value is ignored.

## Failures

The filter fails closed: it never stores the original value on the broker after a failed upload, and never returns an envelope after a failed download ([ADR 0004](adr/0004-fail-closed-on-storage-errors.md)).

### Produce

| Situation | Error code |
| --- | --- |
| The store is unavailable, times out, throttles, or denies access | `REQUEST_TIMED_OUT` |
| Two `active` mappings cover the topic | `REQUEST_TIMED_OUT` |
| The topic name cannot be resolved from its topic ID | `REQUEST_TIMED_OUT` |
| A value on a mapped topic is larger than `maxValueBytes` | `MESSAGE_TOO_LARGE` |
| The uploads of a request do not finish within the [time limit](#time-limit) | `REQUEST_TIMED_OUT` |

`REQUEST_TIMED_OUT` is retriable and does not make clients refresh metadata.

A failure covers the whole produce request. Nothing in it reaches the broker, including partitions that succeeded and topics with no mapping. A partition with no error of its own gets `REQUEST_TIMED_OUT`.

- When `acks` is not 0, the proxy answers with a `ProduceResponse` that carries an error for each partition.
- When `acks` is 0, the proxy closes the connection, because that produce has no response.

### Fetch

| Situation | Error code |
| --- | --- |
| The store is unavailable, times out, throttles, or denies access | `UNKNOWN_SERVER_ERROR` |
| No mapping has the envelope's storage ID | `UNKNOWN_SERVER_ERROR` |
| The topic name cannot be resolved from its topic ID | `UNKNOWN_SERVER_ERROR` |
| The object is larger than the envelope declares | `UNKNOWN_SERVER_ERROR` |
| A response's first batch is not restored within the [time limit](#time-limit) | `UNKNOWN_SERVER_ERROR` |
| The envelope is malformed, or declares more than `maxValueBytes` | `CORRUPT_MESSAGE` |
| The object is missing | `CORRUPT_MESSAGE` |
| The object is shorter than the envelope declares, or its digest does not match | `CORRUPT_MESSAGE` |
| The storage ID names a mapping that does not cover the topic | `CORRUPT_MESSAGE` |

A failure covers one partition. The proxy sets the error on it and clears its records. If downloads of that partition fail with different codes, the partition gets `CORRUPT_MESSAGE`. Other partitions in the same fetch may succeed. A failure in a record that the [fetch limits](#fetch-limits) left out appears on the later fetch that reaches it.

The two codes look different to an application:

- `UNKNOWN_SERVER_ERROR`: the Java consumer logs a warning and fetches again, and the application sees no error. Watch for these in `claim_check_fetch_partitions_failed_total` ([Metrics](#metrics)), because the metrics of Kroxylicious 0.25.0 itself do not record the error codes in responses. The filter also reports each one at `WARN` ([troubleshooting](guides/set-up-claim-check.md#troubleshooting)).
- `CORRUPT_MESSAGE`: the Java consumer raises an error to the application.

Never use `INVALID_RECORD`, `REQUEST_TIMED_OUT`, or `KAFKA_STORAGE_ERROR` on fetch. The codes were checked against the Java clients in kafka-clients 4.3.1.

### Download bounds

- An object larger than the envelope declares is refused while it arrives, so the proxy never buffers it whole.
- The timeout of each download is what is left of the [time limit](#time-limit). It covers the body, not only the response headers, so a body that stops arriving ends the download.

### What failures reveal

Error messages do not include payloads, object keys, or credentials. The filter completes a filter stage exceptionally only when the message cannot be rewritten, because that closes the connection.

## Fetch limits

One fetch response restores at most `maxFetchRestoredBytes`, counted from the original sizes that its envelopes declare, and at most `maxFetchRestoredRecords` values ([ADR 0012](adr/0012-bound-restored-data-per-fetch.md)).

- The filter takes whole record batches, one partition at a time: partitions that are waiting for a turn first, then the others in response order.
- It cuts a partition before the first batch that does not fit and sets no error. Every later batch of that partition is left out too, including control batches and batches without offloaded values. The consumer fetches the rest next.
- A response looks up topic names only once. If a failed partition frees room for one whose name was not looked up, that one is cut before its first batch that holds an envelope, also without an error.
- The first batch that holds an envelope is restored whole, even if it alone is over a limit.
- A partition that is cut without any restored batch is served first in the next response on the same connection. If a response does not include it, it keeps its turn. A connection remembers at most 1,000 absent partitions and forgets those absent longest first.

The limits cover one response. They do not bound the total across connections, and the proxy holds about twice the restored size while it rewrites the records. While the downloads run, it keeps a reference only for the envelopes of the batches it restores. For each partition it also keeps a small count for at most `maxFetchRestoredRecords` + 1 batches, about 20 KB at the default, so that part grows with the number of partitions in a response but not with the envelopes beyond a cut. A producer that writes many envelopes into one batch can exceed the limits, because a batch is never split.

## Time limit

Kroxylicious 0.25.0 closes the connection when a filter takes longer than 20 seconds over one request or response, and no setting changes that time. The filter therefore gives the store calls of each produce request and each fetch response 15 seconds between them ([ADR 0012](adr/0012-bound-restored-data-per-fetch.md)). It makes up to 8 calls at a time and gives each what is left of the 15 seconds as its timeout. Neither number is configurable.

A single upload or download can use all of its timeout. The S3 store gives each attempt the same time as the whole call, so it does not abandon an attempt on a stalled connection early to try again within the same request or response. The producer's retry or the consumer's next fetch does that. A call that fails sooner, for example because it is throttled, is still attempted up to 3 times within its timeout.

Store calls for the same role and topic that wait for credentials share one lookup, across all connections. A lookup accepts at most 256 waiting calls. A further call fails at once as throttled, with the codes under [Produce](#produce) and [Fetch](#fetch). The limit is not configurable.

Looking up topic names counts towards the 15 seconds. Names that have not arrived by then count as unresolved, and their partitions fail with the codes under [Produce](#produce) and [Fetch](#fetch).

When the time runs out on a fetch, the filter cuts each partition before its first batch that was not restored in full, and sets no error. The consumer fetches the rest next. A partition that restored nothing is served first in the next response on the same connection. Only the timeout itself is treated this way: a download that fails for another reason, such as a missing object, fails its partition even when the answer arrives after the time is up.

A response's first batch is the first batch that the filter takes. Partitions that are waiting for a turn are taken first, so it can belong to a later partition of the response. If it is not restored in time and nothing comes before it in its partition, the partition fails with `UNKNOWN_SERVER_ERROR`, because an empty result would hide a batch that never fits. The consumer retries the same offset. A later fetch can succeed when the delay was passing, such as a slow topic name lookup or a stalled connection. A batch that itself needs more than the limit stays at its offset. Lowering `maxFetchRestoredRecords` does not help, because the first batch is restored whole.

When the time runs out on a produce request, the whole request fails with `REQUEST_TIMED_OUT`, and nothing reaches the broker. A retry uploads every value again. A request whose uploads never fit in 15 seconds keeps failing until the producer gives up, and smaller producer requests (`batch.size`, `max.request.size`) help.

## Metrics

The filter registers its meters on Micrometer's global registry, to which the proxy adds its Prometheus registry. They therefore appear beside the proxy's own metrics on `/metrics`, once the proxy configuration enables that endpoint:

```yaml
management:
  endpoints:
    prometheus: {}
```

The endpoint listens on port 9190 by default and has no authentication ([Proxy Guide](https://kroxylicious.io/documentation/0.25.0/html/kroxylicious-proxy/)). Do not expose it outside the network that scrapes it.

| Metric | Tags | What it counts |
| --- | --- | --- |
| `claim_check_produce_requests_failed_total` | `error`: `REQUEST_TIMED_OUT`, `MESSAGE_TOO_LARGE` | [Produce requests](#produce) that the filter failed, including those that closed an `acks=0` connection |
| `claim_check_fetch_partitions_failed_total` | `error`: `UNKNOWN_SERVER_ERROR`, `CORRUPT_MESSAGE` | [Partitions of fetch responses](#fetch) that the filter failed |
| `claim_check_fetch_partitions_cut_total` | `cause`: `fetch_limit`, `time_limit` | Partitions of fetch responses that the filter shortened without an error, for the consumer to fetch the rest |
| `claim_check_fetch_downloads_timed_out_total` | none | Downloads of fetch responses that did not finish within the [time limit](#time-limit), including those never started |
| `claim_check_store_call_duration_seconds` | `operation`: `put`, `get`; `outcome`: `success`, `not_found`, `access_denied`, `throttled_or_unavailable`, `timeout`, `other` | Object store calls and how long each took |
| `claim_check_credential_lookups_rejected_total` | `cause`: `waiter_limit`, `queue_full` | [Credential lookups](#time-limit) that `S3ObjectStore` refused under load |

Every series exists from the time the filter starts and reads zero until something happens. The filter registers the last meter only with `S3ObjectStore`. The values belong to one proxy process. All virtual clusters and `ClaimCheck` filter definitions of that process add to the same series.

- **Failed produce requests.** A request adds one to each error that any of its partitions failed with on its own, so one request can add to both and the two do not sum to a number of requests. The `REQUEST_TIMED_OUT` that the other partitions of a failed request get is not counted: a request rejected only for the size of a value adds to `MESSAGE_TOO_LARGE` alone.
- **Cut partitions.** `time_limit` means that a batch within the [fetch limits](#fetch-limits) was not restored in time. `fetch_limit` means that the limits left the batch out. It includes a partition left for the next response because its topic name was not looked up. A failed partition is not counted as cut.
- **Downloads that timed out.** Downloads for a partition that had failed for another reason are not counted. A partition that fails because its [first batch](#time-limit) was not restored in time is counted in both places: its unfinished downloads here, and the partition under `UNKNOWN_SERVER_ERROR` in `claim_check_fetch_partitions_failed_total`. A download that had started also counts as a store call with outcome `timeout`.
- **Store calls.** `claim_check_store_call_duration_seconds` is a histogram. Its `_count` is the number of calls, and its buckets end at 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, and 15 seconds. A call covers the wait for credentials and every attempt that the S3 store makes, and counts once. A download that arrives and then fails the size or digest check is a `success` here and a `CORRUPT_MESSAGE` partition above.
- **Rejected credential lookups.** `waiter_limit` counts calls turned away because 256 calls already waited for the same lookup. `queue_full` counts lookups refused because the queue for the lookup threads was full. Calls refused because their credentials provider was closing are not counted. A store call that fails this way has outcome `throttled_or_unavailable`.

No metric is tagged with a topic, partition, storage ID, role, bucket, object key, or digest. A topic name is not safe as a tag: a producer chooses the name, and a mapping pattern such as `orders.*` matches names that do not exist, so a client could create series without limit in the proxy and in the metrics database. Topic names can also describe the business to anyone who can read the endpoint. To find the topic behind a count, read the `WARN` log lines.

## Retention

The filter does not delete objects, including those uploaded for a produce request that later failed. The team that owns a mapping's bucket owns its lifecycle rule. Expiration must be at least as long as the longest retention of the mapping's topics, applied to the mapping's `keyPrefix`. Topic compaction and retention delete the envelope from the log and leave the object in place.

Offloaded values have the same confidentiality requirements as Kafka values. Use bucket default encryption. The filter does not encrypt or decrypt payloads itself.

## Configuration

Proxy-wide settings are part of the filter configuration. Bucket, region, and role are not: they belong to mappings. The mapping source and the object store are plugins. Each is named in the filter configuration and has its own configuration block ([ADR 0010](adr/0010-pluggable-mapping-source-and-object-store.md)).

```yaml
filterDefinitions:
  - name: claim-check
    type: ClaimCheck
    config:
      mappingSource: FileMappingSource
      mappingSourceConfig:
        path: /etc/claim-check/mappings.yaml
      objectStore: S3ObjectStore
      objectStoreConfig: {}
      topicOwnership:
        - namespace: team-orders
          topics: ["orders.*"]
defaultFilters:
  - claim-check
```

| Field | Required | Default | Purpose |
| --- | --- | --- | --- |
| `mappingSource` | yes | | Name of the `MappingSource` implementation, for example `FileMappingSource` |
| `mappingSourceConfig` | per source | | Configuration of that implementation |
| `objectStore` | yes | | Name of the `ObjectStore` implementation, for example `S3ObjectStore` |
| `objectStoreConfig` | per store | | Configuration of that implementation |
| `topicOwnership` | yes | | List of `namespace` and `topics` patterns that say which topics each namespace may register |
| `thresholdBytes` | no | `1048576` | Threshold for mappings that do not set their own |
| `maxValueBytes` | no | `16777216` | Reject values on mapped topics larger than this (16 MiB). A mapping cannot raise it |
| `maxFetchRestoredBytes` | no | `67108864` | Most bytes one fetch response restores (64 MiB). See [Fetch limits](#fetch-limits) |
| `maxFetchRestoredRecords` | no | `500` | Most values one fetch response restores |

An unknown implementation name fails proxy startup and lists the known names.

Versions of the filter without fetch limits do not know `maxFetchRestoredBytes` or `maxFetchRestoredRecords`, and fail to start when the configuration sets either one. Remove both before you roll back to such a version. It restores every value of a response, without a limit.

`FileMappingSource` settings:

| Field | Required | Default | Purpose |
| --- | --- | --- | --- |
| `path` | yes | | Path of the mounted file that lists storage mappings |

`S3ObjectStore` settings:

| Field | Required | Default | Purpose |
| --- | --- | --- | --- |
| `endpointOverride` | no | | HTTP(S) endpoint for MinIO or LocalStack, used for both S3 and STS. Test and development only |
| `pathStyleAccess` | no | `false` | Path-style addressing for that endpoint. Test and development only |
| `allowPlaintextEndpoint` | no | `false` | Accept an `http` S3 or STS endpoint. Local testing only |

The envelope, object keys, ownership rule, error codes, how the size, fetch, and time limits apply, and the rule that the filter never deletes are fixed. No plugin can change them. A store reports a failure as not found, access denied, throttled or unavailable, timeout, or other, and the filter chooses the error code. A store also ends each call within the timeout the filter gives it.

### Invalid configuration

Proxy startup fails on:

- an unknown plugin name
- a missing or unreadable mapping file
- `thresholdBytes <= 0`
- `maxValueBytes < thresholdBytes`, or `maxValueBytes` above 2147483647
- `maxFetchRestoredBytes <= 0` or above 2147483647, or `maxFetchRestoredRecords <= 0`
- an invalid `topicOwnership` pattern
- an `http` S3 or STS endpoint without `allowPlaintextEndpoint: true`, whether it comes from `endpointOverride` or from the AWS SDK's own settings ([Credentials and transport](#credentials-and-transport)). The error does not repeat the endpoint
- an endpoint, from `endpointOverride` or the AWS SDK's own settings, that is not an `http` or `https` URL with a host and a port from 1 to 65535, or one in those settings that the SDK cannot use

### Credentials and transport

- The proxy assumes each mapping's role using its own identity, from the default AWS credential chain or a workload identity. It never uses its own identity on team buckets.
- Production S3 connections require TLS with certificate verification. Proxy startup fails on an `http` S3 or STS endpoint unless `allowPlaintextEndpoint` is `true`. Set it only for local testing; the proxy then logs a warning.
- The rule covers `endpointOverride` and the endpoints that the AWS SDK takes from its own settings:
  - the `AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT_URL_STS`, and `AWS_ENDPOINT_URL` environment variables
  - the `aws.endpointUrlS3`, `aws.endpointUrlSts`, and `aws.endpointUrl` system properties
  - `endpoint_url` in the shared AWS configuration file, in a profile or in its `services` section
- `endpointOverride` takes the place of those settings for the filter's own S3 and STS calls. The default credential chain still reads the STS setting, for example to exchange a web identity token, so a plaintext STS setting fails startup even when `endpointOverride` is set.
- The filter reads the shared AWS files for its S3 and STS clients once, at startup, so that a new region uses the settings that were checked. Restart the proxy to apply a change to them.
- The check runs at proxy startup and on every client built later. The default credential chain builds its own clients when it first needs them, so the filter also stops any plaintext AWS SDK request before it is sent while it obtains the proxy identity. The chain may then try its next credential source. Credential sources that do not use an AWS SDK client, such as the instance and container metadata services, are not checked.
- The default credential chain reads the files itself. If they have gained a plaintext endpoint since startup, the proxy logs the reason at `ERROR`, and requests that need that credential source fail. With `allowPlaintextEndpoint: true` such an endpoint is used instead; the warning at startup is the only notice. The chain is rebuilt after 30 seconds, so correcting the setting takes effect without a restart.
- The filter's errors and logs do not repeat an endpoint, but the AWS SDK's own `DEBUG` and `TRACE` logs do, including a rejected one. Keep the `software.amazon.awssdk` loggers at `INFO` or above in production, and never put credentials in an endpoint URL.

### Upgrading a configuration with an `http` endpoint

Earlier versions accepted an `http` `endpointOverride` and only logged a warning, and did not check the AWS SDK's own endpoint settings. An `http` endpoint from either now fails proxy startup. Before you upgrade:

- In production, remove `endpointOverride`, and any `http` endpoint in the [SDK endpoint settings](#credentials-and-transport), to connect to AWS. Do not replace `endpointOverride` with an `https` S3 endpoint: the override applies to STS too, so `sts:AssumeRole` requests would go to that endpoint and offloads would fail.
- For local testing with MinIO or LocalStack over `http`, opt in. Add the setting when you upgrade the plugin, and remove it if you roll back: earlier versions fail to start on a setting they do not know.

```yaml
objectStore: S3ObjectStore
objectStoreConfig:
  endpointOverride: http://localstack:4566
  pathStyleAccess: true
  allowPlaintextEndpoint: true
```

### Upgrading a custom `ObjectStore`

This applies only if you supply your own `ObjectStore`. `S3ObjectStore` needs no change, and neither do configuration or stored objects.

`put` and `get` now take a `Duration timeout` as their last parameter. A store compiled against the earlier interface may still load, but its first upload or download fails with an `AbstractMethodError`. Before you upgrade:

1. Add the parameter to both methods.
2. End each call within the timeout: fail the returned stage with an `ObjectStoreException` whose reason is `TIMEOUT`, also when no time is left. The filter has no timer of its own, so a store that ignores the timeout can hold a request until the proxy closes the connection.
3. Cancel the transfer at that point. Failing the stage alone leaves it running.
4. Rebuild the store against the new version, and deploy both JARs together. To roll back, restore both.

## Filter order

Kroxylicious passes requests through `defaultFilters` (or a virtual cluster's `filters`) in list order and passes responses through in reverse order ([Proxy Guide, Filter chain](https://kroxylicious.io/documentation/0.25.0/html/kroxylicious-proxy/)). The order of `filterDefinitions` does not matter.

Place the claim-check filter last, after any filter that validates or transforms record values:

```yaml
defaultFilters:
  - validation
  - encryption
  - claim-check
```

- **Validation before claim check.** On produce, the claim-check filter replaces the value with an envelope. A filter placed after it sees the envelope, not the payload, so it validates or transforms the wrong bytes.
- **Encryption before claim check.** On produce, the value is encrypted first and the ciphertext is offloaded, so the bucket never holds plaintext. If claim-check runs first, the bucket holds plaintext and the encryption filter encrypts only the envelope. On fetch the reverse order applies automatically: the claim-check filter restores the ciphertext, then the encryption filter decrypts it.
- The threshold and `maxValueBytes` apply to the value as the claim-check filter sees it, which is the ciphertext when encryption runs before it.

Broker-side checks see the envelope too. A topic with broker-side schema validation, such as Confluent Schema Validation, rejects the envelope. Do not map such a topic.

## Decisions

- [Offload record values only](adr/0001-offload-record-values-only.md)
- [Binary claim-check envelope](adr/0002-binary-claim-check-envelope.md)
- [Content-addressed object keys](adr/0003-content-addressed-object-keys.md)
- [Fail closed on storage errors](adr/0004-fail-closed-on-storage-errors.md)
- [Retain objects with topic retention](adr/0005-retain-objects-with-topic-retention.md)
- [Resolve references within configured storage](adr/0006-resolve-references-within-configured-storage.md)
- [Shared non-blocking object store](adr/0007-shared-nonblocking-object-store.md)
- [Team-owned storage mappings](adr/0008-team-owned-storage-mappings.md)
- [Assume one role per storage mapping](adr/0009-assume-one-role-per-storage-mapping.md)
- [Pluggable mapping source and object store](adr/0010-pluggable-mapping-source-and-object-store.md)
- [Plugin distribution layout](adr/0011-plugin-distribution-layout.md)
- [Bound restored data per fetch response](adr/0012-bound-restored-data-per-fetch.md)
