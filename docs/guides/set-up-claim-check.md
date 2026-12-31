# Set up claim check for a team's topics

This guide is for the operator of the proxy and the team that owns the topics. At the end, large values produced through the proxy are stored in the team's bucket and restored on fetch. For every field and default, see the [filter reference](../filter.md). To try the filter locally first, use the [kind environment](../../deploy/README.md).

All account IDs, role names, bucket names, and external IDs below are placeholders.

## Before you start

You need:

- a Kroxylicious 0.25.0 proxy in front of your Kafka cluster
- an AWS identity for the proxy, such as a workload identity
- permission to create S3 buckets and IAM roles for the team
- a checkout of this repository and JDK 21, to build the plugin. The Gradle wrapper is included, and the first build downloads Gradle and the dependencies
- the Kafka command-line tools and the AWS CLI, to verify the setup

## 1. Install the plugin

Build the distribution:

```sh
./gradlew pluginZip
```

Unzip `build/distributions/record-claim-check-plugin.zip` into the proxy's `classpath-plugins/` directory. That adds `classpath-plugins/claim-check/`.

To build a proxy image instead, run `deploy/docker/build-image.sh`.

Kroxylicious 0.25.0 marks loading plugins from that directory as an Alpha feature that may change or be removed without warning ([ADR 0011](../adr/0011-plugin-distribution-layout.md)).

## 2. Limit the proxy's own role

The proxy's role needs `sts:AssumeRole` and nothing on team buckets. Limit it to roles under a dedicated path in the teams' accounts, with one entry for each account:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "sts:AssumeRole",
      "Resource": [
        "arn:aws:iam::111122223333:role/claim-check/*",
        "arn:aws:iam::444455556666:role/claim-check/*"
      ]
    }
  ]
}
```

A `*` in place of the account ID lets the proxy assume a `claim-check/` role in any account that trusts it. Use it only if you cannot list the accounts and have accepted that reach.

## 3. Create the team's bucket

1. Create the bucket in the same account as the team's role. The proxy sends that account as the expected bucket owner.
2. Block public access, and turn on default encryption. Offloaded values are as confidential as Kafka values, and the filter does not encrypt them. With a customer-managed KMS key, the team's role also needs `kms:GenerateDataKey` and `kms:Decrypt` on that key.
3. Add a lifecycle rule on the key prefix that expires objects no sooner than the longest retention of the mapped topics. A shorter expiration makes fetch fail for records that are still in the log.

## 4. Create the team's role

Grant `s3:PutObject` and `s3:GetObject` on the bucket and prefix, and do not grant `s3:DeleteObject`. Add `s3:ListBucket`, limited to the prefix, so a missing object returns 404 and not 403:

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

In the role's trust policy, trust the proxy and require the mapping's external ID:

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

## 5. Register the storage mapping

Allow only platform operators, or the controller that admits mappings, to write the file the proxy reads. The file source trusts the `metadata.namespace` written in the file, so `topicOwnership` does not protect against someone who can edit it. Before you add a team's mapping, check that the namespace is the team's own and that the role and bucket belong to that team.

Add the team's mapping to the file:

```yaml
- apiVersion: claimcheck.example.com/v1alpha1
  kind: StorageMapping
  metadata:
    name: orders-large-payloads
    namespace: team-orders
  spec:
    topics: ["orders.large"]
    bucketName: example-claim-checks-orders
    region: eu-west-1
    roleArn: arn:aws:iam::111122223333:role/claim-check/orders
    externalId: example-external-id-change-me
    keyPrefix: claim-checks/
```

## 6. Configure the filter

Add the filter to the proxy configuration. `topicOwnership` must allow the mapping's namespace to register its topics:

```yaml
filterDefinitions:
  - name: claim-check
    type: ClaimCheck
    config:
      mappingSource: FileMappingSource
      mappingSourceConfig:
        path: /etc/claim-check/mappings.yaml
      objectStore: S3ObjectStore
      topicOwnership:
        - namespace: team-orders
          topics: ["orders.*"]
defaultFilters:
  - claim-check
```

If you run other filters, place `claim-check` last ([filter order](../filter.md#filter-order)).

One fetch response restores at most 64 MiB and 500 values by default, but the first record batch is restored whole even if it is over these limits. For each consumer connection that may be catching up at the same time, allow about twice the byte limit in memory, or twice the restored size of the largest record batch if that is more. The [fetch limits](../filter.md#fetch-limits) lower the first figure only, not the size of a batch. Treat the result as a minimum, because it counts restored values only. The proxy also holds the broker's response and state for the envelopes in it, including those it leaves for a later fetch, and a restore that runs out of time can go on downloading while the consumer retries. Measure with your own traffic before you set the memory limit.

In production, leave `endpointOverride` and `allowPlaintextEndpoint` unset, so that the proxy connects to AWS over TLS. The proxy does not start with an `http` S3 or STS endpoint, whether it comes from `endpointOverride` or from the [AWS SDK's own settings](../filter.md#credentials-and-transport), unless `allowPlaintextEndpoint` is `true`, which is for local testing only. Block that setting in your deployment checks. If you are upgrading a configuration that uses `http`, see [Upgrading](../filter.md#upgrading-a-configuration-with-an-http-endpoint).

Restart the proxy. Later changes to the mapping file apply without a restart.

## 7. Point clients at the proxy

Set the bootstrap address of every producer and consumer that should see original values to the proxy. Clients that bypass it see envelopes.

## 8. Verify

`proxy.example.com:9192` stands for the proxy's bootstrap address. Run the check while no other producer writes to `orders.large`. If the proxy's listener needs TLS or authentication, add `--command-config` with your client properties file to all three Kafka commands. The options are those of Kafka 4.3.1. Older releases use `--producer-property` in place of the producer's `--command-property`, and `--producer.config` and `--consumer.config` in place of `--command-config` on the producer and consumer.

1. Produce a value of 2,000,000 bytes through the proxy and consume it through the proxy. Use a larger value, and raise `max.request.size` with it, if the mapping's threshold is higher than that. The first Kafka command moves the `claim-check-verify` consumer group to the end of the topic, so that the consumer reads only the new record:

   ```sh
   head -c 2000000 /dev/zero | tr '\0' x > value.txt
   echo >> value.txt

   kafka-consumer-groups.sh --bootstrap-server proxy.example.com:9192 --group claim-check-verify \
     --topic orders.large --reset-offsets --to-latest --execute
   kafka-console-producer.sh --bootstrap-server proxy.example.com:9192 --topic orders.large \
     --request-timeout-ms 30000 --command-property max.request.size=3000000 < value.txt
   kafka-console-consumer.sh --bootstrap-server proxy.example.com:9192 --topic orders.large \
     --group claim-check-verify --max-messages 1 --timeout-ms 60000 > consumed.txt

   cmp value.txt consumed.txt && echo "restored unchanged"
   ```

   The last command prints `restored unchanged`. The producer's `max.request.size` defaults to 1 MiB, so the command raises it above the size of the value.

2. List the bucket with an identity that may list it. The proxy's own role may not.

   ```sh
   aws s3 ls s3://example-claim-checks-orders/claim-checks/orders.large/
   ```

   It shows an object of 2,000,000 bytes, named after the SHA-256 of the value.

If no object appears, see [Troubleshooting](#troubleshooting).

## 9. Review the accepted risks before production

The test suites cannot show what these cost in your deployment ([details](../architecture.md#accepted-risks-requiring-deployment-review)):

- **Event-loop stalls:** the first request for a region, or for a role and topic within a region, builds AWS clients on a Netty event loop with no timeout. Measure it under the production CPU limit with the [measurement runbook](measuring-accepted-risks.md).
- **Client eviction and shutdown:** the proxy caches at most 32 regions and 512 credentials providers per region. Check that this covers your regions and topics, that the pod's termination grace period covers closing the clients, and that every producer and consumer tolerates retriable failures during a restart.

## Troubleshooting

The proxy's [metrics](../filter.md#metrics) count failures, but do not name the topic. The proxy logs these messages at `WARN`. A store failure logs only its `reason`, not the HTTP status or AWS error code, so use CloudTrail or S3 access logs for those.

| What you see | Likely cause | What to do |
| --- | --- | --- |
| No object in the bucket, and `Rejected storage mapping` | A field is invalid, the namespace does not own a topic, or the storage ID is used twice | Fix the reason given in the log line |
| No object in the bucket, and no warning | No `active` mapping covers the topic, or the value is not larger than the threshold and does not start with `KRC1` | Check `topics`, `state`, and `thresholdBytes`. A large value on an unmapped topic goes to the broker, which applies its own size limit; `maxValueBytes` does not apply to it |
| `Failed to reload storage mappings` | The mapping file is missing or cannot be parsed. The previous mappings stay in use | Fix the [mapping file](../filter.md#mapping-file) |
| `Conflicting active mappings` | Two `active` mappings cover the topic | Set one to `readOnly` or narrow its topics |
| `Rejecting produce record exceeding maxValueBytes` | The value is too large | Send smaller values, or raise `maxValueBytes` |
| `reason=ACCESS_DENIED` | The trust policy, external ID, role permissions, KMS key, or bucket account is wrong. On fetch, also a missing object when the role lacks `s3:ListBucket` | Recheck steps 2 to 4 |
| `Fetch response ran out of time` | Downloads are slower than the [time limit](../filter.md#time-limit) allows for one response. The consumer gets the rest on later fetches | Check why downloads are slow |
| `First batch of a fetch response was not restored in time`, and a consumer stays at one offset | One batch needs more than the [time limit](../filter.md#time-limit) | Check why downloads are slow. Lowering the fetch limits does not help |
| `Produce request ran out of time`, or producers time out on large batches | Uploads are slower than the [time limit](../filter.md#time-limit) allows for one request | Check why uploads are slow, or lower the producer's `batch.size` or `max.request.size` |
| `Topic name lookup ran out of time` | The broker did not answer the proxy's metadata request within the [time limit](../filter.md#time-limit) | Check the brokers and the network path to them |
| `reason=THROTTLED_OR_UNAVAILABLE` or `reason=TIMEOUT` | S3 or STS is throttling, unreachable, or slow, or the proxy's credential queue is full, or more than 256 calls wait for one credential lookup | Check the network path and AWS service health |
| `reason=NOT_FOUND` | The object was deleted or expired, or the mapping's bucket or `keyPrefix` changed | Check the lifecycle rule and the mapping's history |
| `reason=OTHER` | On fetch, the object is larger than the record's envelope declares. Otherwise an unclassified S3 or STS failure | Inspect the object, who can write to the bucket, and the S3 access logs |
| `Unknown storage id on fetch` | The mapping that wrote the record was removed or renamed | Restore it as `readOnly` |
| `Storage id does not cover topic on fetch` | The mapping's `topics` changed, or the record was copied from another topic | Restore the topic in the mapping's `topics` |
| `Downloaded object failed integrity check` or `Malformed claim-check envelope` | The object or the record was altered, or a value that starts with `KRC1` is not an envelope | Inspect the object and who can write to the bucket and topic |
