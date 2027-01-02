# Load test against S3

This runbook measures the filter against real S3 and says which results would make
[#39](https://github.com/tanya-marfel/record-claim-check/issues/39) (heap across connections),
[#36](https://github.com/tanya-marfel/record-claim-check/issues/36) (oversized batches), and
[#45](https://github.com/tanya-marfel/record-claim-check/issues/45) (batches that exceed the 15 s budget) necessary.

The harness has run only against LocalStack, on one arm64 laptop. It has not run against AWS, on Linux, or with an
instance role. No figure in this repository says how the filter performs against S3.

## How it works

`deploy/loadtest/loadtest.sh` runs everything on one host with Docker Compose, without a Kubernetes cluster. It uses
standard tools:

| Part                                                              | Job                              |
|-------------------------------------------------------------------|----------------------------------|
| The proxy image, with the plugin from your checkout               | What is measured                 |
| One Kafka broker                                                  | Behind the proxy                 |
| `kafka-producer-perf-test` and `kafka-consumer-perf-test`         | The load, run by `client.sh`     |
| The proxy's `claim_check_*` metrics, GC log, and container memory | What the proxy did               |
| Prometheus and Grafana, on `http://127.0.0.1:3000`                | The metrics over time            |
| LocalStack behind Toxiproxy                                       | A rehearsal's store, and a delay |

| Command   | What it does                                                                                               |
|-----------|------------------------------------------------------------------------------------------------------------|
| `batch`   | For each batch shape, restarts the proxy, then produces and fetches one batch at a time                    |
| `lagging` | Writes a backlog, then, for each consumer count, restarts the proxy and starts that many consumers at once |
| `steady`  | Produces at a fixed rate with consumers that keep up                                                       |
| `all`     | All three                                                                                                  |
| `down`    | Removes the containers, and with them the graphs                                                           |

Each run writes `build/loadtest/results/{run}/`. `summary.md` has a section for each step, with what the tools
reported, the proxy's state, peak heap after a GC, time in GC pauses, and the filter counters above zero. The proxy
logs, the metrics of each step, and the tools' full output (`raw/`) sit beside it.

## Rehearse locally

This needs Docker with Compose v2 and JDK 21, and no AWS account. It takes a few minutes. Apart from Grafana's port,
the containers' network has no route out:

```sh
deploy/loadtest/loadtest.sh deploy/loadtest/local.env all
```

```sh
deploy/loadtest/loadtest.sh deploy/loadtest/local.env down
```

It ends with `DONE:` and the path of `summary.md`. Its figures show the shape of the output and nothing else.

To see how the proxy behaves with a slow store, set `S3_DELAY_MILLIS`, from 1 to 60000, in `local.env` or in a copy of
it. Toxiproxy then holds back every response from LocalStack by that long. An upload waits twice, for `100 Continue`
and for the answer, and a download once. With 8 uploads at a time, a batch of 48 values takes at least 12 delays: in a
rehearsal it was acknowledged after 14 s with `1000` and failed with `2500`. The script refuses a delay with
`STORE=aws`, and **no figure from a delayed run is a measurement of S3**.

## What you supply

| Item                            | Where it goes                                   |
|---------------------------------|-------------------------------------------------|
| A region                        | `BUCKET_REGION`                                 |
| An empty bucket in that region  | `BUCKET_NAME`, and `KEY_PREFIX` within it       |
| A role the proxy assumes        | `ROLE_ARN`, and `EXTERNAL_ID`                   |
| An identity for the proxy       | The load host's instance role                   |
| A load host                     | See [Load host](#load-host)                     |
| Production's proxy and traffic  | See [Settings](#settings)                       |
| The decision inputs `N` and `H` | See [Reading the results](#reading-the-results) |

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
the region.

- **Size:** 8 vCPUs and 32 GiB fit the values in `aws.env.example`: the proxy's `PROXY_MEMORY`, Kafka, the producers,
  and up to 50 consumers with `CONSUMER_HEAP` each. Pick a type whose sustained network bandwidth is at least what one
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

To see the graphs from your machine, forward the port, for example with `ssh -L 3000:127.0.0.1:3000`. Anyone who can
reach that port on the host can read them.

Without an instance role, `loadtest.sh` passes `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN`
from its own shell to the proxy container, where `docker inspect` shows them. Use only short-lived credentials that way,
and never write them into the env file.

## Settings

Copy the example and edit it. Git ignores `aws.env`:

```sh
cp deploy/loadtest/aws.env.example deploy/loadtest/aws.env
```

The script reads the file as shell, so quote a value that has spaces. It refuses a shape whose values are not larger
than `THRESHOLD_BYTES`, because they would never be offloaded, and a `THRESHOLD_BYTES` below 1024, because the
consumer tool rounds sizes too coarsely to tell smaller values from their references. The test is only as good as how
closely these match production:

| Setting                                                       | Set it to                                                  |
|---------------------------------------------------------------|------------------------------------------------------------|
| `PROXY_CPUS`, `PROXY_MEMORY`                                  | The proxy pod's limits                                     |
| `PROXY_HEAP`                                                  | The `-Xmx` of the production proxy. See below              |
| `THRESHOLD_BYTES`, `MAX_VALUE_BYTES`, `MAX_FETCH_RESTORED_BYTES`, `MAX_FETCH_RESTORED_RECORDS` | The filter and mapping configuration |
| `BATCH_SHAPES`, `BATCH_SAMPLES`                               | `{records}x{bytes of one value}` for the batches producers send, and the largest one |
| `LAG_CONSUMERS`                                               | Counts up to and beyond what can catch up at once on one proxy |
| `LAG_SHAPE`, `LAG_PARTITIONS`                                 | The shape and partition count of the busiest topic         |
| `LAG_BACKLOG_MIB`                                             | Much more than the 64 MiB one response restores            |
| `LAG_TIMEOUT_SECONDS`                                         | How long a consumer may take to catch up, and the producer to write the backlog |
| `STEADY_SHAPE`, `STEADY_BATCHES_PER_SECOND`, `STEADY_SECONDS` | The peak write rate of one proxy                           |
| `STEADY_PRODUCERS`, `STEADY_CONSUMERS`, `STEADY_PARTITIONS`   | Its producers, consumer groups, and partitions             |
| `GRAFANA_PORT`                                                | A free port, if 3000 is taken                              |

The top of `loadtest.sh` lists every setting with its default. Remove a line to get the default: an empty one is refused,
except `EXTERNAL_ID` and `PROXY_EXTRA_JAVA_OPTIONS`, which may stay empty.

> **The proxy image sets no heap size.** Unless the deployment sets one, the JVM takes a quarter of the container's
> memory limit: 256 MiB of a 1 GiB pod. One fetch response can hold about 128 MiB at the default limits. Set the heap in
> production, for example with `JAVA_OPTIONS=-Xmx2g`, and give the same value to `PROXY_HEAP`. Leaving `PROXY_HEAP`
> unset measures the image's default.

## Run

Read [Cost](#cost) first. Then check the access with one small batch. In `aws.env`, set `BATCH_SHAPES=1x1048577` and
`BATCH_SAMPLES=3`, run this, and put your values back:

```sh
deploy/loadtest/loadtest.sh deploy/loadtest/aws.env batch
```

It stops with `FAIL:` if the proxy cannot offload a value and return it, and the proxy log says why. Then run
everything, in `tmux` or a similar session so that a lost connection does not end it. Interrupting the script, with
Ctrl-C for example, stops the producers and consumers; `down` removes the other containers:

```sh
deploy/loadtest/loadtest.sh deploy/loadtest/aws.env all
```

Run `all` at least twice, at different times of day. The logs and `config/` name your bucket, role, and external ID, so
review them before you share a results directory.

## Reading the results

Two numbers decide most of it. Write them down before you look:

- **`N`**: the most consumer connections that can be catching up at once on one proxy replica, for example after a
  consumer group restarts.
- **`H`**: the heap one production proxy can be given.

The thresholds below (70% of the heap, 10% in GC, 7.5 s) are starting points that leave margin, not limits the filter
has. Change them if your deployment warrants it, and record what you used.

### #39: heap across connections

Steps `lagging-{count}`, with `PROXY_HEAP` set to `H`.

**Necessary** if, for a count up to `N`: the proxy exits or ran out of heap, fewer consumers than the count caught up
while smaller counts all did, the peak heap after a GC is above 70% of `H`, or more than 10% of the time was GC pauses.
If `N` is above what you could measure, extend the growth of the peak per consumer between the two largest counts.
A peak reported as unknown, because no GC pause was logged, decides nothing.
**peak container memory** also counts what lies outside the heap: if it reaches `PROXY_MEMORY`, note it with the result.
In a rehearsal, 4 consumers took a 1 GiB proxy with a 512 MiB heap to its limit, without a kill.

**Not necessary** if every count up to `N` stays within those bounds. Then it closes by documenting the sizing in
`docs/filter.md`. If the heap at `N` exceeds `H` but stops growing with the count, the proxy is limited by S3 or CPU
rather than memory: check that before deciding.

The filter keeps the most state per byte with one record in each batch, so run `lagging` again with
`LAG_SHAPE=1x{value bytes}` if producers send that way.

### #45: batches that exceed the 15 s budget

Steps `batch-{shape}`, one batch in flight. Each batch gets one attempt, on a topic that a single value has already gone
through, so that the time leaves out the first use of the topic. **produce request ms** is the time of the
produce request, and **fetch ms** is what the consumer tool took to read the batch. Together they are the batch's end
to end time without queueing. To extrapolate to a shape you did not run, count at least `r / 8` store calls one after
another, rounded up, for a batch of `r` values.

**Necessary** if, for a shape producers can send:

- fewer batches were acknowledged or fetched back than sampled, with `produce_requests_failed_total` for
  `REQUEST_TIMED_OUT` or store calls with outcome `timeout`,
- the worst **produce request ms** or **fetch ms** is above 7500, half the budget, or
- `fetch_partitions_failed_total` rises with `fetch_downloads_timed_out_total`, and the proxy log repeats
  `First batch of a fetch response was not restored in time` for one topic and partition.

In `steady`, it is also necessary if `REQUEST_TIMED_OUT` keeps rising while store calls are far below 15 s: the store
is fast enough for each value, and the request as a whole does not fit.

A sample that was not timed because priming failed counts neither way: the proxy log says why the single value did not
go through, so look there and run the shape again. The run stops at a shape of which no sample could be primed, and at a
`steady` step in which a producer gave no final report.

**Not necessary** if the largest shape stays well below that and none of these appears. Failed store calls that are not
timeouts are S3's or IAM's, and the [troubleshooting table](set-up-claim-check.md#troubleshooting) says what to check.

### #36: batches over the fetch limits

#36 is about one record batch that restores more than a response's limits, which the filter restores whole. Put the
largest batch a producer can send in `BATCH_SHAPES`, and run `batch` with it, then `lagging` with it as `LAG_SHAPE`.

**Necessary** if producers can send a batch above `MAX_FETCH_RESTORED_BYTES` (64 MiB) and, with that shape, the proxy
exits, the heap peak is above 70% of `H` at a consumer count up to `N`, or **fetch ms** is above 7500.

**Not necessary** for this reason if the largest batch is within the limits or restores within those bounds. The test
says nothing about the other half of #36, envelope-shaped values that reach the log without passing through the
filter's produce side. That is a judgement about who can write to your topics.

## What it does not cover

- Start-up, first use, and shutdown cost. Use [measuring the accepted risks](measuring-accepted-risks.md), which
  measures them on the deployment.
- Whether restored values are correct. The filter's tests do that. This test counts records and their bytes.
- Exact batches under `lagging` and `steady`. The producer tool groups records itself, and the backlog line says how
  many went into a request on average.
- End-to-end latency under steady load. The producer tool's latencies there include the wait for its batch.
- More than one proxy or broker, TLS or SASL between clients, non-Java clients, many topics or roles, and bucket
  throttling.

## When to run it

This is a proposal, and today nothing runs it automatically. Run it before a release, and after a change to the fetch
limits, the store concurrency or the 15 s budget, to the S3 client or its cache, to the Kroxylicious or AWS SDK version,
or to production's CPU, memory, heap, or traffic.

## Cost

Check these against current [S3](https://aws.amazon.com/s3/pricing/) and
[EC2](https://aws.amazon.com/ec2/pricing/on-demand/) prices. The figures are the least one `all` causes with the values
in `aws.env.example`. Retries, downloads after a cut, and repeated runs add to them.

- **The load host**, for every hour it exists, and its disk.
- **PUT requests**, about 8,100: every value of `batch`, the backlog, and `steady` once.
- **GET requests**, about 54,000: the backlog once for each consumer (91 with the counts `1 5 10 25 50`), and the other
  values once for each consumer group.
- **Data transfer**, about 17 GiB up and 107 GiB down. Within one region through a gateway endpoint it is not charged.
  Through a NAT gateway, across regions, or to a machine outside AWS, it is, and is then the largest item.
- **Storage**, about 4 GiB for as long as you keep it. The producer tool seeds its values, so the samples of a shape,
  and the producers of `steady`, repeat each other and overwrite the same objects.
- **KMS requests**, if the bucket uses SSE-KMS, and **CloudTrail data events**, if the account records them.

## Cleanup

Remove the containers, then delete the uploaded values with your own identity and check that nothing is left:

```sh
deploy/loadtest/loadtest.sh deploy/loadtest/aws.env down
```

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
