# Measuring the accepted risks

[Accepted Risks Requiring Deployment Review](../architecture.md#accepted-risks-requiring-deployment-review) names two
risks that the test suites cannot price: event-loop stalls on first use of a client, and the cost of client eviction and
shutdown. A person who knows the deployment must decide whether each is acceptable. This guide says how to collect the
evidence for that decision. It does not make the decision, and nothing in this repository records that anyone has.

Every number below depends on the CPU limit, the node, the network path to the object store, and the mappings. A figure
from another environment, including the rehearsal at the end of this guide, shows what the procedure produces and bounds
nothing. Run it where the proxy will run.

The [load test](load-test.md) takes the same figures from a proxy in Docker, along with heap, latency, and failures.
This guide measures the Kubernetes deployment itself. [How the load tests are designed](../load-testing.md) compares
the two.

## What to collect

| Question                                                                                                                                                   | Why it matters                                                                                                         | Section                                                       |
|------------------------------------------------------------------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------|
| How much longer does the first large produce after a cold start take than a later one, and how long do other connections wait while it builds the clients? | The first use of a region, and of a role and topic within it, builds AWS clients on a Netty event loop with no timeout | [First use after a cold start](#first-use-after-a-cold-start) |
| How many regions and role and topic pairs are first used at once after a restart, and does a steady proxy keep rebuilding clients?                         | The cost multiplies by the number of first uses, and the caches evict beyond 32 regions or 512 providers per region    | [First uses and eviction](#first-uses-and-eviction)           |
| How long does the proxy take to stop, and what do clients see while it does?                                                                               | `FilterFactory.close` has no bound of its own, so the pod's termination grace period has to cover it                   | [Shutdown](#shutdown)                                         |

## Before you start

- Use a proxy that serves no traffic you care about. The first measurement restarts the proxy on every run, and the
  shutdown one deletes its pod. The first measurement needs a proxy deployment with exactly one replica, because the
  load, the cold produce, and the warm produce must reach the same pod, and it refuses to start otherwise.
- Use the proxy's production CPU and memory limits, the production image, and a copy of the production mappings. Without
  the limits, the stall is hidden.
- Use a pod that has the Kafka command-line tools at `/opt/kafka/bin`, plus `sh`, `awk`, `date`, and `pkill`, and a network path
  to the proxy and to the brokers. The `kafka` pod in `deploy/kind` is one; so is any pod running the `apache/kafka`
  image.
- Choose a topic pattern that a mapping covers, and two value sizes: one below the mapping's `thresholdBytes` and one
  above it. The large value must also stay within the filter's `maxValueBytes`, which is 16 MiB unless the filter
  configuration sets it, and which a mapping cannot raise. `SMALL_BYTES`, `LARGE_BYTES`, and `RUNS` must be positive
  whole numbers, and the script refuses anything else before it touches the cluster. It sets each producer's
  `max.request.size` to `LARGE_BYTES` plus 1 MiB and its `buffer.memory` to twice that, and to at least 32 MiB, so
  Kafka's 1 MiB default for a request does not block a larger value. The producer in the tools pod runs with a 512 MiB
  heap.
- Pass an explicit kubeconfig, context, and namespace to every command, so that none of them reaches whatever cluster
  your shell currently points at. Every example below uses a `k` function for that. Set the three variables to yours
  first; the function refuses to run while one of them is unset or empty.

  ```sh
  k() { kubectl --kubeconfig "${KUBECONFIG_FILE:?set KUBECONFIG_FILE}" --context "${KUBE_CONTEXT:?set KUBE_CONTEXT}" --namespace "${NAMESPACE:?set NAMESPACE}" "$@"; }
  ```
- The proxy writes the client-build lines at INFO. Its default logging is WARN for `io.github.tm`, so set
  `KROXYLICIOUS_ROOT_LOG_LEVEL=INFO` on the deployment while you measure, and remove it afterwards:

  ```sh
  k set env deployment/claim-check-proxy KROXYLICIOUS_ROOT_LOG_LEVEL=INFO
  k set env deployment/claim-check-proxy KROXYLICIOUS_ROOT_LOG_LEVEL-
  ```

  INFO adds a few log calls to the path, which is small next to what is measured here.

## First use after a cold start

`deploy/kind/measure-first-use.sh` does the following on each run, so that the figures can be compared:

1. Restarts the proxy and waits until it is ready.
2. Starts a steady load of small, inline records through one connection. They never reach the object store, so any wait
   they show comes from the proxy, not from S3.
3. Ten seconds later, produces one large record through a new connection: the cold produce.
4. Produces the same large record again: the warm produce, which uses the clients the cold one built.
5. Reports the two latencies, their difference, the median of the load's per-window maximum latencies, and the largest
   maximum latency in the window around the cold produce.

The script stops with a `FAIL:` message and a non-zero status instead of printing a row when a producer exits with an
error or reports no record sent, when the load's producer exits with an error or does not report all 1,500 of its
records sent (Kafka's performance tool only prints a send that fails after it was accepted, and counts it out of the
total, so the total is the only sign), when the load reports no latency during the first large produce or none outside
it, or when a `kubectl` call fails. A run that stops also stops the load and deletes both of its topics, so the next run
starts clean. A zero in a row is therefore a measurement, not a failed step.

Run it against the kind environment with its defaults, or point it at another deployment:

```sh
deploy/kind/measure-first-use.sh

KUBECONFIG_FILE=$HOME/.kube/staging-config KUBE_CONTEXT=staging NAMESPACE=kafka \
  TOOLS_DEPLOYMENT=kafka-tools PROXY_DEPLOYMENT=claim-check-proxy PROXY_SELECTOR=app=claim-check-proxy \
  PROXY_BOOTSTRAP=claim-check-proxy.kafka:9192 BROKER_BOOTSTRAP=kafka-bootstrap.kafka:9092 \
  SMALL_BYTES=100 LARGE_BYTES=2000000 RUNS=10 \
  deploy/kind/measure-first-use.sh
```

It reads `build/kind/kubeconfig` unless you give `KUBECONFIG_FILE`, so it cannot reach another cluster by accident. The
topics it creates are named `orders.measure.<time>.<run>`, so a mapping must cover `orders.*`, or the script's topic
name must be changed to one your mappings cover.

How to read the columns:

- **`first_use_ms`** is the cold latency minus the warm one. It includes building the S3 and STS clients, the first
  credential exchange, and loading the classes that path needs, which is what a restarted proxy pays. It also includes
  the first connection to the object store.
- **`load_max_during_first_use_ms`** against **`load_median_max_ms`** is the evidence for the event-loop stall. If the
  first is much larger, requests on other connections waited while the loop built clients. Only connections on the same
  event loop wait, so a proxy with more event loops shows this for a smaller share of its connections.
- The log lines at the end give the thread that built the clients. A name that starts `multiThreadIoEventLoopGroup` is a
  Netty event loop.

Repeat with enough runs to see the spread, and with the largest value size that matters, since upload time adds to the
cold figure. Decide the acceptable stall against your clients' `request.timeout.ms` and your latency objectives, and
against how often the proxy restarts.

## First uses and eviction

After a restart under real traffic, count the builds:

```sh
for pod in $(k get pods -l app.kubernetes.io/name=claim-check-proxy -o name); do
  echo "$pod regions=$(k logs "$pod" --since=10m | grep -c 'Created AWS clients for region=')" \
    "providers=$(k logs "$pod" --since=10m | grep -c 'Created assume-role credentials provider')"
done
```

`regions` is the number of regions first used on that pod, and `providers` the number of credentials providers it built.
The filter keeps one provider for each role, external ID, and topic, because the session name that identifies a provider
is derived from the topic. That name is cut to 64 characters, so topics that share their first 52 characters share a
provider. Each replica builds its own. Compare the counts with the caps of 32 regions and 512 providers
per region.

The mappings bound the regions, because a region is only used if a mapping names it:

```sh
k get configmap claim-check-mappings -o jsonpath='{.data.mappings\.yaml}' | grep -E '^ +(region|roleArn):' | sort -u
```

They do not bound the providers. A region's working set is the number of distinct topics in use that its mappings cover,
for each role and external ID, so a single role can pass 512 on its own. Use the `providers` count from above. The log
line does not name the region, so a total below 512 means no region can be over its cap, and a total above it needs the
topics split by region. Do not count distinct session names instead: one topic used under two roles is two providers with
one session name.

Then check for rebuilds. Take the same counts over a window long after the restart, while traffic is steady. A count
above zero for a region or topic seen before means a cache evicted it and a later request paid the build again, so the
working set exceeds the cap. Event-loop stalls recur in that case, and not only after a restart.

## Shutdown

Run a steady stream of large records through the proxy, delete the proxy's pod, and record how long it takes and what
the clients see:

```sh
topic=orders.measure.shutdown.$(date +%s)
k exec deploy/kafka -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --topic "$topic" --partitions 1 --replication-factor 1

pod=$(k get pods -l app.kubernetes.io/name=claim-check-proxy -o jsonpath='{.items[0].metadata.name}')
k get pod "$pod" -o jsonpath='{.spec.terminationGracePeriodSeconds}{"\n"}'

k logs -f "$pod" --timestamps > shutdown-pod.log &
k exec deploy/kafka -- /opt/kafka/bin/kafka-producer-perf-test.sh \
  --bootstrap-server claim-check-proxy:9192 --topic "$topic" \
  --num-records 600 --record-size 5000 --throughput 20 --reporting-interval 1000 \
  --command-property acks=all --command-property delivery.timeout.ms=60000 > shutdown-load.log &

sleep 15
start=$(date +%s)
k delete pod "$pod" --wait=true
echo "removed after $(( $(date +%s) - start )) s"
wait
```

Use the deployment's own tools pod, bootstrap addresses, record size, and rate. Then read:

- **`shutdown-pod.log`** for the lines from `Shutting down` to `Shut down completed`. The gap between their timestamps
  is the proxy's own stop time.
- **The removal time** against `terminationGracePeriodSeconds`. A removal that takes the whole grace period means the
  kubelet killed the process, so the clients' closes did not finish in time.
- **`shutdown-load.log`** for the producer's warnings and its per-second maximum latency. A retriable error that the
  client retried through is expected. A record that the client gave up on is not.

The Java clients are the only ones the failure behavior was verified for
([ADR 0004](../adr/0004-fail-closed-on-storage-errors.md)). Repeat this with the other client libraries that produce
through the proxy.

Delete the test topic afterwards. Objects uploaded by either measurement stay in the bucket until its lifecycle rule
expires them.

```sh
k exec deploy/kafka -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic "$topic"
```

## Recording the result

Keep the result with the deployment's own records, not here. Each row needs the environment it came from:

| Item                                                                     | Value |
|--------------------------------------------------------------------------|-------|
| Proxy image, CPU and memory limits, replicas                             |       |
| Event-loop threads (the `multiThreadIoEventLoopGroup` names in the log)  |       |
| Regions, role and topic pairs in the mappings                            |       |
| Cold and warm large produce, and `first_use_ms`, over N runs             |       |
| Largest wait of other connections during first use                       |       |
| Builds in the ten minutes after a restart, and builds in a steady window |       |
| Removal time, `terminationGracePeriodSeconds`, and what the clients saw  |       |
| Decision, who made it, and the date                                      |       |

## Rehearsal on the kind environment

The procedure was run once on 2026-12-20 against the kind environment (`deploy/kind`) on a laptop: arm64, Docker
Desktop, the proxy limited to one CPU, LocalStack as the store over plaintext HTTP, and `RUNS=5` with 100-byte and
5,000-byte values.

| Run | Cold large (ms) | Warm large (ms) | First use (ms) | Load median of window maxima (ms) | Load maximum during first use (ms) |
|-----|-----------------|-----------------|----------------|-----------------------------------|------------------------------------|
| 1   | 560             | 116             | 444            | 8                                 | 248                                |
| 2   | 539             | 114             | 425            | 8                                 | 292                                |
| 3   | 542             | 115             | 427            | 8                                 | 247                                |
| 4   | 546             | 114             | 432            | 8                                 | 244                                |
| 5   | 543             | 112             | 431            | 8                                 | 263                                |

The log named a `multiThreadIoEventLoopGroup` thread as the one that built the clients and the credentials provider,
which confirms that the build runs on an event loop. In that environment, a connection that shared the loop waited
roughly 250 to 290 ms while it built, against a typical window maximum of 8 ms.

A shutdown with a 20 records per second stream of 5,000-byte values removed the pod in 4 seconds against a termination
grace period of 30. The log showed `Shutting down` at 09:46:38 and `Shut down completed` at 09:46:42. The producer
logged `NETWORK_EXCEPTION`, retried, and delivered all 600 records, and its largest per-second maximum latency was 6.5
seconds.

These are single runs from one laptop, with a local emulator and no real network. They show that the procedure works and
what its output looks like, and nothing about a deployment: the real figures depend on the limit, the node, and the path
to S3.
