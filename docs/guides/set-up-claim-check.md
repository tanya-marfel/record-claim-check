# Set up claim check for a team's topics

This guide is for the operator of the proxy and the team that owns the topics. At the end, large values produced through the proxy are stored in the team's bucket and restored on fetch. For every field and default, see the [filter reference](../filter.md). To try the filter locally first, use the [kind environment](../../deploy/README.md).

All account IDs, role names, bucket names, and external IDs below are placeholders.

## Before you start

You need:

- a Kroxylicious 0.25.0 proxy in front of your Kafka cluster
- an AWS identity for the proxy, such as a workload identity
- permission to create S3 buckets and IAM roles for the team

## 1. Install the plugin

Build the distribution:

```sh
./gradlew pluginZip
```

Unzip `build/distributions/record-claim-check-plugin.zip` into the proxy's `classpath-plugins/` directory. That adds `classpath-plugins/claim-check/`.

To build a proxy image instead, run `deploy/docker/build-image.sh`.

Kroxylicious 0.25.0 marks loading plugins from that directory as an Alpha feature that may change or be removed without warning ([ADR 0011](../adr/0011-plugin-distribution-layout.md)).

## 2. Limit the proxy's own role

The proxy's role needs `sts:AssumeRole` and nothing on team buckets. Limit it to roles under a dedicated path:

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

## 3. Create the team's bucket

1. Create the bucket in the same account as the team's role. The proxy sends that account as the expected bucket owner.
2. Turn on default encryption. Offloaded values are as confidential as Kafka values, and the filter does not encrypt them.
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

Add the team's mapping to the file the proxy reads:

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

Restart the proxy. Later changes to the mapping file apply without a restart.

## 7. Point clients at the proxy

Set the bootstrap address of every producer and consumer that should see original values to the proxy. Clients that bypass it see envelopes.

## 8. Verify

1. Produce a value larger than the threshold (1 MiB by default) through the proxy, and consume it through the proxy. It comes back unchanged. Raise the producer's `max.request.size`, which defaults to 1 MiB, above the size of the value.
2. List the bucket. It holds one object under `claim-checks/orders.large/`.

If no object appears, search the proxy log for `Rejected storage mapping`. The line gives the reason.

## 9. Review the accepted risks before production

The test suites cannot show what these cost in your deployment ([details](../architecture.md#accepted-risks-requiring-deployment-review)):

- **Event-loop stalls:** the first request for a region, or for a role and topic within a region, builds AWS clients on a Netty event loop with no timeout. Measure it under the production CPU limit with the [measurement runbook](measuring-accepted-risks.md).
- **Client eviction and shutdown:** the proxy caches at most 32 regions and 512 credentials providers per region. Check that this covers your regions and topics, that the pod's termination grace period covers closing the clients, and that every producer and consumer tolerates retriable failures during a restart.
