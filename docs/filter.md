# Claim-check filter

This document defines the filter's behavior. Tests are written against it.

The filter runs inside a Kroxylicious proxy. Producers and consumers keep their existing clients and serializers. A client that reads the broker directly sees envelopes, not the original values.

Teams own topics. A team that expects large payloads on a topic registers a storage mapping for it: a bucket and the role the proxy assumes to reach it. Topics whose messages stay small do not need the proxy.

## Storage mappings

A storage mapping tells the proxy where the large values of a topic go and which role to use. A team registers it as a `StorageMapping` resource in its own namespace. The resource name is the storage ID that goes into the envelope.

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

Rules:

- At most one `active` mapping may cover a topic. New uploads use it.
- A `readOnly` mapping is used only to restore records written earlier. To move a topic to another bucket, add a new `active` mapping and mark the old one `readOnly`.
- `bucketName`, `region`, `roleArn`, and `keyPrefix` of a mapping that has been used must not change. Create a new mapping instead.
- Do not delete a mapping, its bucket, or its role while records that reference it are within topic retention.
- A namespace may register only topics it owns. A mapping for a topic outside the namespace's allowed patterns is ignored and reported.
- If two `active` mappings cover one topic, produce to that topic fails until the conflict is removed.
- A topic with no mapping is not offloaded. Produce passes it through unchanged.
- A storage ID must be unique across all namespaces. If two or more otherwise valid mappings share one, all of them are rejected.

A topic entry is a topic name or a glob pattern of at most 249 characters: letters, digits, `.`, `_`, `-`, `*` (any run of characters, including none), and `?` (exactly one character). A namespace may register a pattern only if one of its ownership patterns matches every topic the registered pattern matches.

The filter reads mappings through a `MappingSource` plugin ([ADR 0010](adr/0010-pluggable-mapping-source-and-object-store.md)). The `FileMappingSource` that ships with the filter reads a mounted YAML file that contains a list of these resources. A source that reads Kubernetes resources, or a controller that writes the file, can replace it without changing the filter, and the filter has no Kubernetes dependency. The ownership, uniqueness, and validation rules apply to every source. The proxy keeps an immutable snapshot and swaps it atomically on reload. Filter methods read only the snapshot. If the source cannot be read at startup, the proxy fails to start. If a reload fails, the proxy keeps the last good snapshot and reports the failure.

### Mapping file

`FileMappingSource` accepts a YAML list of resources, a stream of YAML documents, or a Kubernetes-style object with an `items` list, such as a `StorageMappingList`. The wrapper's own `kind` is not checked. The file must be a regular file of at most 4 MiB. The source reads it every 5 seconds and reloads when the content changes.

A file is rejected as a whole, and not entry by entry, when it cannot be parsed: malformed YAML, duplicate keys, an entry whose `kind` is present and is not `StorageMapping`, or a field of the wrong type, such as a quoted `thresholdBytes`. At startup the proxy then fails to start. On reload it keeps the last good snapshot.

## What is offloaded

On produce, a record value larger than the mapping's `thresholdBytes` is uploaded to the mapping's bucket and replaced with an envelope. The default threshold is 1 MiB (`1048576`). A value of exactly `thresholdBytes` stays in the record. A value larger than `maxValueBytes` fails the produce.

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

A value that does not start with `KRC1` is a normal record. On fetch it is returned unchanged. A value that starts with `KRC1` but has a bad version, a truncated header, a negative size, a storage ID length of 0 or one that does not match the remaining bytes, or an invalid storage ID fails the fetch. So does a digest or size that does not match the downloaded object.

## Object keys

The object key is `{keyPrefix}{topic}/{sha256hex}`. `{sha256hex}` is the lowercase hex SHA-256 of the original value. `keyPrefix` comes from the mapping and defaults to empty.

A produce retry of the same bytes overwrites the same object. Identical values on one topic share one object.

The proxy derives the key. A record never supplies one. On fetch the storage ID must name a mapping that covers the topic being read, whether `active` or `readOnly`. Any bucket, endpoint, or URL in a record value is ignored.

## Failures

A failed upload fails the produce. The proxy does not send the original value or an envelope to the broker.

- When `acks` is not 0, return a short-circuit `ProduceResponse` with a per-partition error.
- When `acks` is 0, close the connection. That produce has no response.

A failure covers the whole produce request. Nothing in it reaches the broker, including partitions that succeeded and topics with no mapping. A partition with no error of its own gets `REQUEST_TIMED_OUT`.

A failed download fails the fetch. The proxy does not return the envelope as the record value. A download is bounded by the size the envelope declares: an object larger than that is refused while it arrives, so the proxy never buffers it whole and never restores it. It is bounded in time as well: the client's call timeout covers the body, not only the response headers, so a body that stops arriving ends the fetch on that budget instead of holding it open.

- Set the error on the affected partition and clear that partition's records.
- Other partitions in the same fetch may succeed.

The error codes differ between produce and fetch. They were checked against the Java clients in kafka-clients 4.3.1; see [ADR 0004](adr/0004-fail-closed-on-storage-errors.md).

On produce:

- `REQUEST_TIMED_OUT` when the store is unavailable, times out, throttles, or denies access, or when the topic's mapping is in conflict. It is retriable and does not make clients refresh metadata.
- `MESSAGE_TOO_LARGE` when the value is larger than `maxValueBytes`.

On fetch:

- `UNKNOWN_SERVER_ERROR` when the store is unavailable, times out, throttles, or denies access, or when no mapping with the envelope's storage ID is known. The consumer logs a warning and fetches again, and the application sees no error. Report these through proxy metrics and logs.
- `CORRUPT_MESSAGE` when the envelope is malformed, the digest or size does not match, the object is missing, or the storage ID names a mapping that does not cover the topic. The Java consumer raises an error to the application.
- Never use `INVALID_RECORD`, `REQUEST_TIMED_OUT`, or `KAFKA_STORAGE_ERROR` on fetch.

Error messages do not include payloads, object keys, or credentials. Do not complete the filter stage exceptionally unless the message cannot be rewritten. An exceptional stage closes the connection.

## Retention

The filter does not delete objects. The team that owns a mapping's bucket owns its lifecycle rule. Expiration must be at least as long as the longest retention of the mapping's topics, applied to the mapping's `keyPrefix`. Topic compaction and retention delete the envelope from the log and leave the object in place.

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
| `maxValueBytes` | no | `16777216` | Reject values larger than this (16 MiB). A mapping cannot raise it |

An unknown implementation name fails proxy startup and lists the known names.

`FileMappingSource` settings:

| Field | Required | Default | Purpose |
| --- | --- | --- | --- |
| `path` | yes | | Path of the mounted file that lists storage mappings |

`S3ObjectStore` settings:

| Field | Required | Default | Purpose |
| --- | --- | --- | --- |
| `endpointOverride` | no | | HTTP(S) endpoint for MinIO or LocalStack. Test and development only |
| `pathStyleAccess` | no | `false` | Path-style addressing for that endpoint. Test and development only |

The envelope, object keys, ownership rule, error codes, size limits, and the rule that the filter never deletes are fixed by the filter. No implementation can change them. A store reports failures as not found, access denied, throttled or unavailable, timeout, or other, and the filter chooses the error code ([ADR 0004](adr/0004-fail-closed-on-storage-errors.md)).

Mapping fields:

| Field | Required | Default | Purpose |
| --- | --- | --- | --- |
| `topics` | yes | | Topic names or glob patterns the mapping covers |
| `bucketName` | yes | | Bucket for uploads and downloads |
| `region` | yes | | AWS region of the bucket |
| `roleArn` | yes | | Role the proxy assumes for this mapping |
| `externalId` | no | | External ID sent when assuming the role. The platform should require it |
| `keyPrefix` | no | empty | Prefix for every object key |
| `thresholdBytes` | no | filter-wide value | Offload values strictly larger than this |
| `state` | no | `active` | `active` or `readOnly` |

Invalid configuration fails proxy startup: an unknown plugin name, a missing or unreadable mapping file, `thresholdBytes <= 0`, `maxValueBytes < thresholdBytes`, `maxValueBytes` above 2147483647, or an invalid `topicOwnership` pattern. A mapping that is invalid is rejected and reported, and it does not stop other mappings from loading. A mapping is invalid when `bucketName`, `region`, or `roleArn` is blank or malformed, or when its `topics` are empty. `roleArn` must look like `arn:aws:iam::{12-digit account}:role/{path and name}`. It is also invalid when `region` is not an AWS region known to the SDK, when `externalId` is not 2 to 1224 characters from letters, digits, and `_+=,.@:/-`, or when `keyPrefix` is longer than 512 UTF-8 bytes, starts with `/`, or contains `..`, `\`, whitespace, or control characters.

The proxy assumes each mapping's role using its own identity from the default AWS credential chain or a workload identity. It does not use its own identity for team buckets. Production S3 connections require TLS with certificate verification. `endpointOverride` may use HTTP only in test and development configuration.

## Runtime

Implement `ProduceRequestFilter` and `FetchResponseFilter`, not the generic request and response interfaces. Rewrite records with `RecordStream` from `kroxylicious-kafka-message-tools` so batches, headers, control records, and producer fields stay intact.

Resolve storage from the mapping snapshot. Create stores and credentials providers on first use, keep them in size-bounded caches, and close them when evicted and from `FilterFactory.close`. Close an evicted resource away from the filter thread: tearing down a client's connection pool blocks. Group resources whose lifetimes depend on each other, so none is left using a closed one. Filter methods must not block, with one known exception: the first use of a region or topic builds its client or credentials provider on the calling thread, and only callers that need that same region or topic wait for it. Uploads and downloads return `CompletionStage`. Bound anything that can queue behind a slow dependency, and shed rather than accumulate. A cache holds at most its capacity at every moment, counting the keys still being built; when every slot is being built, refuse a new key retriably rather than letting the cache grow past its bound. Handing an async client work that still has to resolve is not the same as not blocking: check what the client does on the calling thread before it reaches its own timed pipeline, resolve such values first, and bound that wait yourself where the client's timeout does not reach it.

Log topic, partition, value size, and a short digest prefix. Do not log payloads, full object keys, URLs, credentials, or authorization headers. Redact a failure a dependency may log itself before handing it back to that dependency: the AWS SDK logs whatever escapes its background credential refresh, so an assume-role failure is replaced where it is thrown rather than where the filter reports it.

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

## Operator notes

Install the plugin by unzipping `record-claim-check-plugin.zip`, built by `./gradlew pluginZip`, into the proxy's `classpath-plugins/` directory. That adds `classpath-plugins/claim-check/`. Alternatively build an image with `deploy/docker/build-image.sh`. Kroxylicious 0.25.0 marks loading plugins from that directory as an Alpha feature that may change or be removed without warning ([ADR 0011](adr/0011-plugin-distribution-layout.md)).

The proxy's own role needs `sts:AssumeRole` and nothing on team buckets. Limit it to roles under a dedicated path:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "sts:AssumeRole",
      "Resource": "arn:aws:iam::*:role/claim-check/*"
    }
  ]
}
```

Each team creates a role for its mapping. Its permission policy grants `s3:PutObject` and `s3:GetObject` on the bucket and prefix. It does not grant `s3:DeleteObject`. Add `s3:ListBucket` on the bucket, limited to the prefix, so a missing object returns 404 and not 403:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetObject"],
      "Resource": "arn:aws:s3:::example-claim-checks-orders/claim-checks/*"
    },
    {
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::example-claim-checks-orders",
      "Condition": { "StringLike": { "s3:prefix": "claim-checks/*" } }
    }
  ]
}
```

Its trust policy trusts the proxy and requires the mapping's external ID:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": { "AWS": "arn:aws:iam::111122223333:role/claim-check-proxy" },
      "Action": "sts:AssumeRole",
      "Condition": { "StringEquals": { "sts:ExternalId": "example-external-id-change-me" } }
    }
  ]
}
```

All account ids, role names, bucket names, and external IDs above are placeholders.

Set the bucket lifecycle expiration to at least the longest retention of the mapping's topics. A shorter expiration makes fetch fail for records that are still in the log.

Clients that bypass the proxy see envelopes. Point every producer and consumer that should observe original values at the proxy bootstrap.

Before the proxy takes production traffic, review two accepted risks against your own deployment. The test suites run against fakes and a loopback LocalStack container, so they cannot show what these cost in production. The reasoning is in [Accepted Risks Requiring Deployment Review](architecture.md#accepted-risks-requiring-deployment-review).

- **Event-loop stalls:** the first request for a region, or for a role and topic within a region, builds its AWS clients on a Netty event loop, with no timeout. Measure that first use under the production CPU limit after a cold start ([measurement runbook](guides/measuring-accepted-risks.md)), and decide whether the stall is acceptable or the clients must be built before traffic arrives.
- **Client eviction and shutdown:** the caches hold at most 32 regions and 512 credentials providers per region, and these limits are fixed. Check that they cover your regions and topics, that the pod's termination grace period covers closing the clients, and that every producer and consumer tolerates the retriable failures that in-flight requests get during a restart.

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
