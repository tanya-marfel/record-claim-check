# How the load tests are designed

This page explains what the load tests ask, how each measurement answers it, why it is built that way, and what it
cannot show. It is for people who change the filter or the harness.

- To **run** the tests, use the [load test runbook](guides/load-test.md) and
  [measuring the accepted risks](guides/measuring-accepted-risks.md).
- To **look up** a command, setting, metric, or column, use the [load test reference](load-test-reference.md).

## What the tests are for

The unit and integration tests show that the filter is correct. They run with fakes, an in-VM broker, or LocalStack
over loopback, so they cannot show what the filter costs under a production proxy's CPU and memory limits, over a real
network to S3. The load tests exist to price five open questions:

| Question                                                                 | Where it is tracked                                                     |
|--------------------------------------------------------------------------|-------------------------------------------------------------------------|
| Does the heap hold when many connections restore values at once?         | [#39](https://github.com/tanya-marfel/record-claim-check/issues/39)     |
| Do batches that restore more than a response's limits cause trouble?     | [#36](https://github.com/tanya-marfel/record-claim-check/issues/36)     |
| Do batches exist that cannot be offloaded or restored within 15 s?       | [#45](https://github.com/tanya-marfel/record-claim-check/issues/45)     |
| How long does the first use of a client stall an event loop?             | [Accepted risks](architecture.md#accepted-risks-requiring-deployment-review) |
| What does client eviction and shutdown cost?                             | [Accepted risks](architecture.md#accepted-risks-requiring-deployment-review) |

Each test produces evidence. None of them passes or fails on its own: a person compares the figures with what their
deployment can afford.

## Two kinds of measurement

| Kind                          | Runs on                              | Answers                                                              |
|-------------------------------|--------------------------------------|----------------------------------------------------------------------|
| **Load test harness**         | One host, Docker Compose             | Heap, latency, failures, and start-up and shutdown of one proxy      |
| **Accepted-risk measurements** | The proxy's Kubernetes deployment   | First-use stall, client eviction, and shutdown as a pod is deleted   |

The harness can run against S3 or, as a **rehearsal**, against LocalStack. A rehearsal checks that the harness works
and shows how the proxy behaves in general. Its figures say nothing about S3.

The harness code also has its own tests, which run in `./gradlew check`. They test the harness, not the filter's
performance.

## The shape of the harness

```mermaid
flowchart LR
    subgraph host["One load host (Docker Compose)"]
        LoadGen["loadgen<br/>Java producers and consumers"]
        Proxy["proxy<br/>plugin under CPU, memory, and heap limits"]
        Kafka["kafka<br/>one broker, envelopes only"]
        LoadGen -->|"records"| Proxy
        Proxy -->|"envelopes"| Kafka
        LoadGen -->|"create topics"| Kafka
        LoadGen -->|"read /metrics and /livez"| Proxy
    end
    Proxy -->|"put and get values"| Store["S3 and STS<br/>(LocalStack in a rehearsal)"]
```

- **One host and Docker Compose, not a cluster.** A run is repeatable on a laptop or one EC2 instance, and needs no
  Kubernetes access. The container limits stand in for the pod limits.
- **The proxy image under test.** The plugin is built from the checkout, so a run measures the code you have.
- **A load generator of its own.** Kafka's performance tools cannot send batches of a chosen shape, check that each
  value comes back unchanged, start many consumers at the same moment, or read the proxy's metrics between steps. The
  filter has no byte counters, so throughput has to come from the clients.
- **One broker.** It holds only envelopes, so it is not what is being measured.

## How each measurement works

### Latency per batch

**Question:** how long does one batch of a given shape take to offload and restore?

The `batch` step produces one batch, waits for the acknowledgement, and repeats. It then reads the topic back with
fetch limits so small that the broker returns one batch at a time. A **shape** is `{records}x{bytes of one value}`.

With one batch in flight, the latency is that of the batch's own store calls and not of a queue in front of them. The
filter runs at most 8 store calls at a time for a request or response, so a batch of `r` offloaded values needs at
least `r / 8`, rounded up, store calls one after another. That rule is how a shape that was not run can be estimated.

**Blind spots:** it says nothing about contention between connections, and the first sample of a shape includes
connecting.

### Consumers lagging at once

**Question:** how much heap does the proxy need when many consumers restore values at the same time?

The `lagging` step first writes a backlog. Then, for each consumer count, it restarts the proxy and starts that many
consumers together, each reading every partition from the beginning.

- **A backlog much larger than one response restores** (64 MiB by default) keeps every consumer behind for many
  responses, so their buffers exist at the same time.
- **The broker's fetch limits apply to envelopes**, which are small. One response from the broker can reference far
  more restored bytes than it carries, and the filter's own limits are what bound it.
- **A new proxy for each count** makes heap peaks comparable: nothing is left over from the count before.
- **A start barrier** makes the consumers arrive together, which is the worst case after a consumer group restarts.

**Blind spots:** consumers are assigned partitions directly, so group rebalancing is absent, and every consumer reads
the same topic with one role.

### Steady load

**Question:** what are end-to-end latency and failures when the proxy keeps up?

The `steady` step starts consumers at the end of a topic, then producers that send batches at a fixed total rate. Each
producer waits for a batch's acknowledgement before it sends the next. A store too slow for the rate therefore shows as
a lower acknowledged rate. Compare the two rates before you read the latencies.

Producers start only when every consumer is ready, because a consumer that joins late would skip records and make the
end-to-end figures look better than they are.

**Blind spots:** one traffic shape and one rate at a time.

### First use and restart

**Question:** what does a restart cost, and do clients lose anything across one?

The `lifecycle` step has two parts.

1. **First use**, repeated: restart the proxy, send small records that stay below the threshold, and after 10 seconds
   produce one large record, then another. The first builds the AWS clients and the credentials, the second reuses
   them. The small records never reach the store, so a delay in them during the first large produce comes from the
   proxy.
2. **Restart under load:** produce at a steady rate, stop the proxy a third of the way through, start it again, and
   then read every acknowledged record back and check it.

**Blind spots:** stopping a container is not deleting a pod. Endpoint removal and replacement are missing, which is why
the accepted-risk measurements exist.

### Accepted-risk measurements on Kubernetes

**Question:** what do the two accepted risks cost where the proxy will run?

These use the deployment itself, with its limits, mappings, and network path, and are described step by step in
[measuring the accepted risks](guides/measuring-accepted-risks.md):

- **First use:** `deploy/kind/measure-first-use.sh` restarts the single replica and compares a cold with a warm produce
  while a small load runs.
- **First uses and eviction:** counted from the proxy's log lines, after a restart and again while traffic is steady. A
  build seen again in a steady window means a cache evicted the client.
- **Shutdown:** delete the pod under load, and compare the time with the pod's termination grace period.

The harness and this script both compare cold with warm, but they do not compute the baseline the same way, so compare
each only with itself. See the [reference](load-test-reference.md#accepted-risk-figures).

## Choices that apply to every step

- **Random values.** They do not compress, and because object keys are content-addressed, equal values would share one
  object and hide store calls.
- **A checksum on every record.** A consumer counts any value that was not restored unchanged. A run with one is a bug,
  whatever its timings.
- **Counters read as differences.** The proxy's metrics are read before and after a step. If the proxy is gone, the
  report shows `-`, not zero.
- **Heap from the GC log.** The proxy exposes no JVM metrics, so the harness starts it with `-Xlog:gc:stdout:uptime`
  and reads the pauses. The share of time in GC is taken over the whole life of the proxy process.
- **Heap is set on purpose.** The proxy image sets no maximum heap, so without one the JVM takes a quarter of the
  container's memory. Give a run the heap production has.
- **An optional delay in rehearsals.** LocalStack answers almost at once. A
  [relay](guides/load-test.md#rehearse-a-slow-store) can hold back each answer to show behavior near the 15 s budget. It
  imitates latency only.

## When the load tests run

**Today they run only by hand.** No workflow, schedule, or release step runs them. CI runs `./gradlew check`, which
tests the harness code, and builds the proxy image. No run against S3 has been made yet.

The following triggers are a **proposal**. Nothing enforces them, and they are for the maintainers to accept or change.

| When                                                                       | Run                                                                 |
|----------------------------------------------------------------------------|---------------------------------------------------------------------|
| Before a release                                                           | `all` against S3, and the accepted-risk measurements on the deployment |
| A change to the fetch limits, store-call concurrency, or the 15 s budget   | A rehearsal with and without a delay, then `batch` and `lagging` against S3 |
| A change to the S3 store, its client caches, or start-up and shutdown      | `lifecycle` against S3, and the accepted-risk measurements          |
| A Kroxylicious or AWS SDK upgrade                                          | `all` against S3                                                    |
| A change to the production proxy's CPU, memory, heap, or traffic           | `all` against S3 with the new values                                |
| A change to the harness                                                    | A rehearsal of the steps it touches                                 |

A run is comparable with another only if the host type, the proxy limits, the settings, and the revision are recorded
with it. Run a test against S3 at least twice, at different times of day.

## From figures to decisions

The runbook states which results make each issue necessary, under
[reading the results](guides/load-test.md#reading-the-results). Its thresholds (70 % of the heap, 10 % of time in GC,
7.5 s per batch) are proposals that leave margin for slow requests and uneven load. They are not limits the filter has.

## What the load tests do not cover

- More than one proxy replica, or more than one broker. Kafka and the load generator share the proxy's host and compete
  for its CPU and network.
- TLS between clients, proxy, and broker, and other filters in the chain. Both add CPU and memory.
- Clients other than Java.
- Many topics, roles, or regions, so nothing about client eviction under the harness.
- Envelope-shaped values written directly to the broker, and compressed batches of equal values, which pack the most
  envelopes into a byte.
- Bandwidth limits, throttling, and errors from S3, unless they happen during a run.
