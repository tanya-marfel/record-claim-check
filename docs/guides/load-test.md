# Load test against S3

This runbook measures the filter against real S3 and says which results would make
[#39](https://github.com/tanya-marfel/record-claim-check/issues/39) (heap across connections),
[#36](https://github.com/tanya-marfel/record-claim-check/issues/36) (oversized batches), and
[#45](https://github.com/tanya-marfel/record-claim-check/issues/45) (batches that exceed the 15 s budget) necessary.

The harness has run only against LocalStack, on one arm64 laptop. It has not run against AWS, on Linux, or with an
instance role. No figure in this repository says how the filter performs against S3.

## How it works

`deploy/loadtest/loadtest.sh` runs three containers on one host with Docker Compose. It uses no Kubernetes cluster.

| Container | What it is                                                                                              |
|-----------|---------------------------------------------------------------------------------------------------------|
| `kafka`   | One Kafka 4.3.1 broker. It holds only envelopes                                                         |
| `proxy`   | The proxy image with the plugin built from your checkout, under the CPU, memory, and heap limits you set |
| `loadgen` | Java producers and consumers ([source](../../src/loadTest/java)) on the `apache/kafka` image             |

A rehearsal adds `localstack` in place of S3 and STS, and `store-delay` if [a delay](#rehearse-a-slow-store) is set.

Values are random, so they do not compress and every record is its own object. Each carries a checksum, and a consumer
counts any value that was not restored unchanged. The load generator reads the proxy's `claim_check_*`
[metrics](../filter.md#metrics) before and after each step. Throughput comes from the load generator, because the filter
has no byte counters. Heap comes from the JVM's GC log, because the proxy exposes no JVM metrics.

| Command     | What it does                                                                                                   |
|-------------|----------------------------------------------------------------------------------------------------------------|
| `plan`      | Prints the least number of S3 requests and bytes the settings will cause. Sends nothing to AWS                 |
| `batch`     | Produces and fetches one batch at a time, for each batch shape                                                  |
| `lagging`   | Writes a backlog, then, for each consumer count, restarts the proxy and starts that many consumers at once      |
| `steady`    | Produces at a fixed rate with consumers that keep up                                                            |
| `lifecycle` | Cold and warm produce after a restart, start-up and shutdown times, and a restart under load                    |
| `all`       | All of the above                                                                                                |
| `down`      | Removes the containers                                                                                          |

## Rehearse locally

This needs Docker with Compose v2 and JDK 21, and no AWS account. It takes a few minutes, and the containers' network
has no route out:

```sh
deploy/loadtest/loadtest.sh deploy/loadtest/local.env all
```

```sh
deploy/loadtest/loadtest.sh deploy/loadtest/local.env down
```

It ends with `DONE:` and the path of `summary.md`. Its figures show the shape of the output and nothing else.

### Rehearse a slow store

LocalStack answers almost at once, so a plain rehearsal says little about a slow store. To see how the proxy behaves
then, set `S3_DELAY_MILLIS` in `local.env`, or in a copy of it, and run as above:

```properties
S3_DELAY_MILLIS=1500
```

| `S3_DELAY_MILLIS`     | Meaning                                                                          |
|-----------------------|----------------------------------------------------------------------------------|
| unset or `0`, default | No delay. The proxy talks to LocalStack directly                                 |
| `1` to `60000`        | The `store-delay` container holds back the answer to each request by that long   |
| anything else         | `loadtest.sh` stops before it starts a container                                 |

A run against AWS cannot be delayed: with `STORE=aws`, a delay above 0 stops `loadtest.sh` before it starts a
container, and the relay is defined only in the LocalStack Compose file. `summary.md` states the delay in its header.

The delay is added once to each request, whatever its size, to S3 and to STS alike. It imitates latency only, not
bandwidth, throttling, errors, or a spread of response times. A batch of `r` offloaded values takes at least `r / 8`,
rounded up, times the delay, so 48 values at 1500 ms take at least 9 s, and at 2500 ms they cannot fit the 15 s budget:
the batch fails, with **produce requests failed** and **store calls timed out**. A step that asks for a rate the delayed
store cannot keep up with, such as `steady` or the load across a restart, sends less than asked, and its latencies
include the time records waited in the producer.
**No figure from a delayed run is a measurement of S3**, and none of them decides an issue.

## What you supply

| Item                              | Where it goes                                    |
|-----------------------------------|--------------------------------------------------|
| A region                          | `BUCKET_REGION`                                  |
| An empty bucket in that region    | `BUCKET_NAME`, and `KEY_PREFIX` within it        |
| A role the proxy assumes          | `ROLE_ARN`, and `EXTERNAL_ID`                    |
| An identity for the proxy         | The load host's instance role                    |
| A load host                       | See [Load host](#load-host)                      |
| Production's proxy and traffic    | See [Settings](#settings)                        |
| The decision inputs `N` and `H`   | See [Reading the results](#reading-the-results)  |

### Bucket

- In the same account as the role, because the proxy sends that account as the expected bucket owner.
- Block all public access. Keep default encryption on. With a customer-managed KMS key, the role also needs
  `kms:GenerateDataKey` and `kms:Decrypt` on that key.
- Leave versioning off, or a delete during cleanup keeps every object as an old version.
- Add a lifecycle rule that expires `claim-checks/loadtest/` after 1 day, as a backstop for the cleanup.

Use a bucket made for this test. Do not point the test at a bucket that holds offloaded production values.

### IAM

The role, here `claim-check/loadtest`, gets this policy and no other. It has no `s3:DeleteObject`, because the filter
never deletes:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetObject"],
      "Resource": "arn:aws:s3:::example-claim-checks-loadtest/claim-checks/loadtest/*"
    },
    {
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::example-claim-checks-loadtest",
      "Condition": { "StringLike": { "s3:prefix": "claim-checks/loadtest/*" } }
    }
  ]
}
```

`s3:ListBucket` makes a missing object return 404 instead of 403. The role trusts only the proxy's identity, with the
external ID:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": { "AWS": "arn:aws:iam::111122223333:role/claim-check-loadtest-host" },
      "Action": "sts:AssumeRole",
      "Condition": { "StringEquals": { "sts:ExternalId": "example-external-id-change-me" } }
    }
  ]
}
```

The host's instance role gets only the right to assume that role:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "sts:AssumeRole",
      "Resource": "arn:aws:iam::111122223333:role/claim-check/loadtest"
    }
  ]
}
```

The cleanup runs under your own identity, which needs `s3:ListBucket` and `s3:DeleteObject` on the same bucket and
prefix.

### Load host

One Linux EC2 instance in the bucket's region, so that latency is close to production's and the data transfer stays in
the region. A laptop gives latency and bandwidth figures of your internet line, and pays for the download.

- **Size:** the memory of `PROXY_MEMORY` plus `LOADGEN_HEAP` plus 2 GiB for Kafka, and some headroom. 8 vCPUs and
  32 GiB fit the values in `aws.env.example`. Pick a type whose sustained network bandwidth is at least what one
  production proxy node has, and record the type with the results.
- **Software:** Git, Docker with the Compose v2 plugin, and JDK 21. Your user must be able to run `docker`.
- **Disk:** 30 GiB free for images, the Gradle cache, and logs.
- **Network:** add an S3 gateway VPC endpoint to the instance's subnet. Through a NAT gateway, every uploaded and
  downloaded byte is charged.
- **Instance metadata:** the proxy runs in a container, one network hop further from the metadata service than the
  host, so IMDSv2 needs a hop limit of 2:

  ```sh
  aws ec2 modify-instance-metadata-options --instance-id i-0123456789abcdef0 --http-put-response-hop-limit 2 --http-tokens required
  ```

Without an instance role, `loadtest.sh` passes `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN`
from its own shell to the proxy container, where `docker inspect` shows them. Use only short-lived credentials that way,
and never write them into the env file.

## Settings

Copy the example and edit it. Git ignores `aws.env`:

```sh
cp deploy/loadtest/aws.env.example deploy/loadtest/aws.env
```

The test is only as good as how closely these match production:

| Setting                                                                             | Set it to                                                                                  |
|-------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------|
| `PROXY_CPUS`, `PROXY_MEMORY`                                                        | The proxy pod's limits                                                                     |
| `PROXY_HEAP`                                                                        | The `-Xmx` of the production proxy. See the warning below                                  |
| `THRESHOLD_BYTES`, `MAX_VALUE_BYTES`, `MAX_FETCH_RESTORED_BYTES`, `MAX_FETCH_RESTORED_RECORDS` | The filter and mapping configuration. Unset means the filter's default           |
| `BATCH_SHAPES`                                                                      | `{records}x{bytes of one value}` for each kind of batch producers send, and the largest one |
| `LAG_CONSUMERS`                                                                     | Counts up to and beyond the consumers that can catch up at once on one proxy               |
| `LAG_SHAPE`, `LAG_PARTITIONS`                                                       | The shape and partition count of the busiest topic                                         |
| `LAG_BACKLOG_MIB`                                                                   | Much more than the 64 MiB one response restores, so consumers stay behind together         |
| `STEADY_SHAPE`, `STEADY_BATCHES_PER_SECOND`, `STEADY_SECONDS`                       | The peak write rate of one proxy                                                           |
| `STEADY_PRODUCERS`, `STEADY_CONSUMERS`, `STEADY_PARTITIONS`                         | Its producer and consumer connections and partitions                                       |
| `GRACE_SECONDS`                                                                     | The pod's `terminationGracePeriodSeconds`                                                  |
| `LOADGEN_HEAP`                                                                      | About 128 MiB for each consumer of the largest `LAG_CONSUMERS` count, and at least 4 GiB   |

The other settings and their defaults are in
[`Settings`](../../src/loadTest/java/io/github/tm/claimcheck/loadtest/Settings.java). The script reads the env file as
shell, so quote a value that has spaces.

> **The proxy image sets no heap size.** Unless the deployment sets one, the JVM takes a quarter of the container's
> memory limit: 256 MiB of a 1 GiB pod. One fetch response can hold about 128 MiB at the default limits. Set the heap in
> production, for example with `JAVA_OPTIONS=-Xmx2g`, and give the same value to `PROXY_HEAP`. Leaving `PROXY_HEAP`
> unset measures the image's default.

## Run

See what the settings cost first:

```sh
deploy/loadtest/loadtest.sh deploy/loadtest/aws.env plan
```

Then check the access with one small run of the first step. In `aws.env`, set `BATCH_SHAPES=1x1048577` and
`BATCH_SAMPLES=3`, run this, and put your values back:

```sh
deploy/loadtest/loadtest.sh deploy/loadtest/aws.env batch
```

It stops with an exception if values are not offloaded, and the proxy log in the results directory says why. **batches
ok** 3 and **failed store calls** 0 mean that the role, the trust policy, and the bucket work. All settings have to be in
the env file, because the load generator reads that file and not your shell.

Then run everything, in `tmux` or a similar session so that a lost connection does not end it:

```sh
deploy/loadtest/loadtest.sh deploy/loadtest/aws.env all
```

`steady` runs for `STEADY_SECONDS`, 600 by default, and the load across the restart for `SHUTDOWN_SECONDS`. How long the
other steps take depends on S3 and the network. Each invocation writes a new directory under `build/loadtest/results/`.
`summary.md` holds the tables, and the proxy logs sit beside it. Run `all` at least twice, at different times of day.

The logs and `config/` name your bucket, role, and external ID. Review them before you share the directory.

## Reading the results

Two numbers decide most of it. Write them down before you look:

- **`N`**: the most consumer connections that can be catching up at once on one proxy replica, for example after a
  consumer group restarts.
- **`H`**: the heap one production proxy can be given.

The thresholds below (70% of the heap, 10% in GC, 7.5 s) are starting points that leave margin for slow S3 requests and
uneven load, not limits the filter has. Change them if your deployment warrants it, and record what you used.

### Heap with many consumers lagging

Tables **Consumers lagging at once** and **Proxy heap**, rows `lagging-{count}`.

| Column                           | Meaning                                                                                                                    |
|----------------------------------|----------------------------------------------------------------------------------------------------------------------------|
| peak after a GC, after a full GC | Heap still in use after a collection. The first includes garbage the collection did not reach, the second is what was live |
| time in GC pauses                | Over the life of that proxy process                                                                                        |
| container memory peak            | Heap, direct buffers, and the rest of the JVM. The pod limit has to cover it                                               |
| proxy at the end                 | `exited exit=3` is an `OutOfMemoryError`                                                                                   |
| proxy stayed up                  | `unknown` means that the last probe failed, too few times to call the proxy gone. The counters of that row are then `-`    |
| caught up, MiB/s                 | Consumers that read the whole backlog, and the rate of all of them together                                                |

**#39 is necessary** if, for a count up to `N`, any of these happens with `PROXY_HEAP` set to `H`:

- the proxy exits, or consumers do not catch up within `LAG_TIMEOUT_SECONDS` while the counts below it do,
- the peak after a GC is above 70% of `H`, or
- more than 10% of the time is GC pauses.

If `N` is above what you could measure, take the growth of the peak per consumer between the two largest counts, extend
it to `N`, and apply the same 70%.

**#39 is not necessary** if every count up to `N` stays within those bounds. Then it closes by documenting the sizing
in `docs/filter.md`, which is its third option. If the heap at `N` exceeds `H` but stops growing with the count, the
proxy is limited by S3 or CPU rather than by memory: check that before deciding.

The worst case for the state the filter keeps for each batch is one record in each batch. Run `lagging` once more with
`LAG_SHAPE=1x{value bytes}` if producers send that way.

### Latency per batch

Table **Latency per batch**, one row for each shape, one batch in flight at a time.

- **produce ms**: from the first send of the batch to the acknowledgement of all of it.
- **fetch ms**: between one batch arriving at the consumer and the next. The first of a shape includes connecting.
- **put s, get s**: the filter's own store call times, which include the wait for credentials and the SDK's retries.
  They are interpolated within coarse buckets (up to 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, and 15 s). The
  **bound** column is the smallest bucket that held every call. `> 15.00` there means that some call took longer than
  the largest bucket, and a percentile that falls beyond it reads 15.

The filter runs 8 store calls at a time, so a batch of `r` offloaded values takes at least `r / 8`, rounded up, store
calls one after another. Use that to extrapolate to a shape you did not run.

**#45 is necessary** if, for a shape that producers can send:

- batches failed, or **batches fetched** is below **batches ok**, which means a batch never arrived, or
- **produce ms** p99 or **fetch ms** p99 is above 7500, half the budget.

**#45 is not necessary** if the largest shape stays well below that here and under `steady`, and no step shows the
events in the next section.

### Fetch cuts and time-outs

The counter columns of each table.

| Column                                         | What it says                                                                     |
|------------------------------------------------|----------------------------------------------------------------------------------|
| cut: fetch limit                               | Expected with a backlog: the response was full and the consumer fetched the rest |
| cut: time limit, downloads timed out           | A response ran out of its 15 s. The consumer fetched the rest later              |
| fetch partitions failed                        | With downloads timed out, a first batch did not fit in the 15 s                  |
| failed store calls, store calls timed out      | Store calls that did not succeed, and those of them that ran out of time         |
| credential lookups rejected                    | The filter refused to queue more work for STS                                    |

**#45 is necessary** if **fetch partitions failed** rises together with **downloads timed out**, every failed store call
is a timeout, and the proxy log repeats `First batch of a fetch response was not restored in time` for the same topic and
partition: S3 answers, and the batch does not fit. A single such line can be a stalled connection, which the next fetch
gets past.

Time-limit cuts with no failed partition mean the proxy is saturated but consumers progress. If they are frequent under
`lagging`, look at the bandwidth of the host before the filter, and count them towards #39 if the heap peaks rise with
them.

For other causes, the proxy log names the reason, and the
[troubleshooting table](set-up-claim-check.md#troubleshooting) says what to check. `THROTTLED_OR_UNAVAILABLE` under load
is a finding about the bucket or the prefix, not one of the three issues.

### Produce failures

**batches failed**, **produce requests failed**, and **producer retries** in the tables **Latency per batch** and
**Steady load**.

A produce request that runs out of its 15 s fails its unfinished uploads as timeouts, so it shows as **produce requests
failed** beside **store calls timed out**.

**#45 is necessary** if a shape fails every time, or if **produce requests failed** keeps rising under `steady` while
every failed store call is a timeout and **put s p99** is far below 15 s: the store is fast enough for each value, and
the request as a whole does not fit. Each retry uploads all of it again. Failed store calls that are not timeouts are
S3's or IAM's, and the producer's retry is the designed answer. A few timeouts that do not recur are stalled
connections.

Under `steady`, also compare **batches/s acknowledged** with the rate asked. If it is lower with no failures, the host,
the producers, or S3 could not keep up, so the latencies are those of a saturated system.

### Batches over the fetch limits

#36 is about one record batch that restores more than a response's limits, which the filter restores whole. Put the
largest batch a producer can send in `BATCH_SHAPES` and run `batch` with that shape alone, then `lagging` with it as
`LAG_SHAPE`.

**#36 is necessary** if producers can send a batch above `MAX_FETCH_RESTORED_BYTES` (64 MiB) and, with that shape, the
proxy exits, the heap peak is above 70% of `H` at a consumer count up to `N`, or the fetch is above 7500 ms. The last is
also #45, and splitting a batch would answer both.

**#36 is not necessary** for this reason if the largest batch is within the limits, or restores within those bounds.
The test cannot say anything about the other half of #36, envelope-shaped values that reach the log without passing
through the filter's produce side. That is a judgement about who can write to your topics.

### Start-up and shutdown

Tables **First use after a restart**, **Start-up and shutdown**, and **Clients across a proxy restart**. They are the
evidence for the [accepted risks](measuring-accepted-risks.md), and **none of their results makes #39, #36, or #45
necessary**.

| Result                                                       | What it calls for                                                                  |
|--------------------------------------------------------------|------------------------------------------------------------------------------------|
| **small records ms, max during cold** far above the median   | The first use stalls an event loop. Decide it against your latency objectives       |
| Exit code 137, or a shutdown time close to `GRACE_SECONDS`   | The clients did not close in time. Raise the grace period, or open an issue         |
| **given up by the producer** above 0                         | A restart lost the producer's patience. Check `delivery.timeout.ms` and the restart |
| Acknowledged records not all read back, or a wrong value     | A bug. Stop and report it                                                          |

This measures a restart on Docker, not the pod deletion, endpoint removal, and replacement of a Kubernetes rollout. To
measure those, use [measuring the accepted risks](measuring-accepted-risks.md) on the deployment.

## What it does not cover

- One proxy, one broker, both on one host with the load generator. Kafka and the load generator compete for its CPU and
  network.
- Plaintext between clients, proxy, and broker, and no other filter in the chain. TLS and record encryption add CPU and
  memory.
- Java clients only.
- Few topics, one role, and one region, so nothing about client eviction.
- Envelope-shaped values written directly to the broker, and compressed batches of equal values, which pack the most
  envelopes into a byte.

## Cost

The drivers, with what the values in `aws.env.example` cause. `plan` prints the counts for yours. Check them against
current [S3](https://aws.amazon.com/s3/pricing/) and [EC2](https://aws.amazon.com/ec2/pricing/on-demand/) prices.

- **The load host**, for every hour it exists, and its disk.
- **Data transfer**, about 18 GiB up and 120 GiB down with the example values. Within one region through a gateway
  endpoint it is not charged. Through a NAT gateway, across regions, or to a machine outside AWS, it is, and is then the
  largest item.
- **PUT requests**, about 9,000, and **GET requests**, about 61,000. Most GETs come from `lagging`, which downloads the
  backlog once for each consumer: 91 times with the counts `1 5 10 25 50`.
- **Storage**, about 18 GiB for as long as you keep it.
- **KMS requests**, if the bucket uses SSE-KMS, and **CloudTrail data events**, if the account records them for the
  bucket.

`plan` gives the least. Retries, cuts that download a value again, and repeated runs add to it. `sts:AssumeRole` is not
charged.

## Cleanup

Remove the containers:

```sh
deploy/loadtest/loadtest.sh deploy/loadtest/aws.env down
```

Delete the uploaded values with your own identity, and check that nothing is left:

```sh
aws s3 rm s3://example-claim-checks-loadtest/claim-checks/loadtest/ --recursive
```

```sh
aws s3 ls s3://example-claim-checks-loadtest/claim-checks/loadtest/ --recursive --summarize
```

Then delete what you created for the test: the instance, the gateway endpoint, the two roles and their policies, the
instance profile, and the bucket. Delete `deploy/loadtest/aws.env` if you no longer need it.

## Record the result

Keep `summary.md` with the deployment's records, with the instance type, `N`, `H`, the thresholds you used, and the
decision on each of #39, #36, and #45. Put the decision and the figures behind it on the issue.
