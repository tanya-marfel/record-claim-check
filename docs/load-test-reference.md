# Load test reference

Commands, settings, metric sources, report columns, and result files of the load test harness, and the figures of the
accepted-risk measurements. For the reasoning, read [how the load tests are designed](load-testing.md). For the steps,
use the [runbook](guides/load-test.md).

## Commands

```text
deploy/loadtest/loadtest.sh ENV_FILE COMMAND
```

| Command     | Proxy restarts                              | Topics (prefix `loadtest.{run}.`) | Report tables                                                                                  |
|-------------|---------------------------------------------|-----------------------------------|------------------------------------------------------------------------------------------------|
| `plan`      | Starts no container but the load generator  | None                              | Requests and bytes, not under a heading                                                        |
| `batch`     | Once                                        | `batch.{shape}`                   | Latency per batch, Proxy heap                                                                  |
| `lagging`   | For the backlog and for each consumer count | `lagging`                         | Consumers lagging at once, Proxy heap                                                          |
| `steady`    | Once                                        | `steady`                          | Steady load, Proxy heap                                                                        |
| `lifecycle` | For each first-use run and for the load     | `first-use`, `shutdown`           | First use after a restart, Start-up and shutdown, Clients across a proxy restart, Proxy heap   |
| `all`       | As above                                    | All of them                       | All of them                                                                                    |
| `down`      | Removes the containers                      | Removed with the broker           | None                                                                                           |

`all` runs `plan`, `batch`, `lagging`, `steady`, and `lifecycle` in that order.

## Settings

The env file is read as a shell script by `loadtest.sh`, and as an env file by the load generator. A setting that the
load generator reads must be in the file, not only in your shell. The default applies when a setting is not set.
`aws.env.example` and `local.env` are the two files in `deploy/loadtest`.

### Store

| Setting           | Default                   | `local.env`  | Meaning                                                                          |
|-------------------|---------------------------|--------------|----------------------------------------------------------------------------------|
| `STORE`           | `aws`                     | `localstack` | `aws` or `localstack`                                                            |
| `BUCKET_NAME`     | required                  | set          | Bucket of the mapping                                                            |
| `BUCKET_REGION`   | required                  | `us-east-1`  | Region of the bucket                                                             |
| `ROLE_ARN`        | required                  | set          | Role the proxy assumes                                                           |
| `EXTERNAL_ID`     | none                      | set          | External ID of that role                                                         |
| `KEY_PREFIX`      | `claim-checks/loadtest/`  | default      | Key prefix of the mapping                                                        |
| `S3_DELAY_MILLIS` | `0`                       | `0`          | Delay added to each request in a rehearsal, up to `60000`. Refused with `STORE=aws` |

Without an instance role, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN` are passed from your
shell to the proxy container. Do not put them in the env file.

### Proxy and host

| Setting                    | Default                   | `aws.env.example` | `local.env` | Meaning                                                        |
|----------------------------|---------------------------|-------------------|-------------|----------------------------------------------------------------|
| `PROXY_IMAGE`              | `claim-check-proxy:loadtest` | default        | default     | Image name to build and run                                    |
| `PROXY_CPUS`               | `2`                       | `2`               | `1`         | CPU limit of the proxy container                               |
| `PROXY_MEMORY`             | `4g`                      | `4g`              | `1g`        | Memory limit of the proxy container                            |
| `PROXY_HEAP`               | the image's default       | `2g`              | `512m`      | `-Xmx` of the proxy                                            |
| `PROXY_EXTRA_JAVA_OPTIONS` | none                      | not set           | not set     | Appended to the proxy's Java options                           |
| `LOADGEN_HEAP`             | `8g`                      | `12g`             | `1g`        | Heap of the load generator                                     |
| `GRACE_SECONDS`            | `30`                      | `30`              | default     | Time a proxy gets to stop in `lifecycle`                       |
| `SKIP_BUILD`               | `false`                   | not set           | not set     | `true` skips the build of the load generator and the image     |

### Filter limits

An unset value leaves the filter's [default](filter.md#configuration).

| Setting                       | Filter default        | Meaning                                              |
|-------------------------------|-----------------------|------------------------------------------------------|
| `THRESHOLD_BYTES`             | `1048576`             | Mapping threshold, a positive whole number           |
| `MAX_VALUE_BYTES`             | `16777216` (16 MiB)   | `maxValueBytes`                                      |
| `MAX_FETCH_RESTORED_BYTES`    | `67108864` (64 MiB)   | `maxFetchRestoredBytes`                              |
| `MAX_FETCH_RESTORED_RECORDS`  | `500`                 | `maxFetchRestoredRecords`                            |

Two limits of the filter cannot be set: a 15 s time budget for the store calls of a request or response, and 8 store
calls at a time.

### Workload

| Setting                       | Step      | Default                                              | `aws.env.example` | `local.env`                 |
|-------------------------------|-----------|------------------------------------------------------|-------------------|-----------------------------|
| `BATCH_SHAPES`                | batch     | `1x1048577 8x1048577 32x2097152 4x16777216 48x2097152` | as default      | `1x1048577 8x1048577 48x2097152` |
| `BATCH_SAMPLES`               | batch     | `20`                                                 | `30`              | `3`                         |
| `LAG_CONSUMERS`               | lagging   | `1 5 10 25 50`                                       | as default        | `1 4`                       |
| `LAG_PARTITIONS`              | lagging   | `12`                                                 | `12`              | `4`                         |
| `LAG_SHAPE`                   | lagging   | `4x2097152`                                          | `4x2097152`       | `4x2097152`                 |
| `LAG_BACKLOG_MIB`             | lagging   | `1024`                                               | `1024`            | `128`                       |
| `LAG_BACKLOG_PRODUCERS`       | lagging   | `2`                                                  | default           | default                     |
| `LAG_TIMEOUT_SECONDS`         | lagging   | `600`                                                | default           | `120`                       |
| `STEADY_SHAPE`                | steady    | `4x2097152`                                          | `4x2097152`       | default                     |
| `STEADY_BATCHES_PER_SECOND`   | steady    | `2`, over all producers                              | `2`               | default                     |
| `STEADY_SECONDS`              | steady    | `600`                                                | `600`             | `20`                        |
| `STEADY_PRODUCERS`            | steady    | `4`                                                  | default           | `2`                         |
| `STEADY_CONSUMERS`            | steady    | `2`                                                  | default           | `2`                         |
| `STEADY_PARTITIONS`           | steady    | `12`                                                 | default           | `4`                         |
| `FIRST_USE_RUNS`              | lifecycle | `5`                                                  | `5`               | `2`                         |
| `FIRST_USE_VALUE_BYTES`       | lifecycle | `2097152`                                            | default           | default                     |
| `SHUTDOWN_SHAPE`              | lifecycle | `1x2097152`                                          | default           | default                     |
| `SHUTDOWN_BATCHES_PER_SECOND` | lifecycle | `10`                                                 | default           | default                     |
| `SHUTDOWN_SECONDS`            | lifecycle | `60`                                                 | `60`              | `30`                        |

### Client configuration

The load generator fixes these, so that a run is comparable with another.

| Client                  | Configuration                                                                                     |
|-------------------------|---------------------------------------------------------------------------------------------------|
| Producers               | `acks=all`, `delivery.timeout.ms=120000`, `request.timeout.ms=30000`; batch and buffer sizes follow the shape |
| Consumers               | Partitions assigned directly, no group, no auto commit                                            |
| Consumers of `batch`    | `fetch.max.bytes=1` and `max.partition.fetch.bytes=1`, so each poll returns one batch             |

## Metric sources

| Source                              | What the harness takes from it                                                       |
|-------------------------------------|--------------------------------------------------------------------------------------|
| Proxy `/metrics`, `claim_check_*`   | Store calls and their durations, failures, cuts, time-outs, rejected lookups         |
| Proxy `/metrics`, `netty_allocator_memory_used` | Peak pooled memory, sampled every second in `lagging`                    |
| Proxy `/livez`                      | Whether the proxy is still there                                                     |
| Proxy log, GC lines                 | Heap occupancy and GC pauses                                                         |
| Proxy log, start and stop lines     | Start-up and shutdown times                                                          |
| Container                           | Memory peak (`memory.peak` of its cgroup), status, exit code, `OOMKilled`            |
| Load generator's clients            | Latency, throughput, retries, errors, and checksum results                           |

The [filter reference](filter.md#metrics) defines the `claim_check_*` metrics. The harness uses no `kroxylicious_*`
metrics, and there are no byte counters.

## Report tables

Latency percentiles are nearest-rank percentiles of the samples of that step, in milliseconds. `-` means no sample, or
counters that could not be read.

### Latency per batch

| Column                              | Definition                                                                     |
|-------------------------------------|--------------------------------------------------------------------------------|
| batch shape                         | `{records}x{bytes of one value}`                                               |
| batches ok, batches failed          | Batches acknowledged, and batches with at least one failed record. A shape stops after 3 failures in a row |
| produce ms p50, p95, p99, max       | From the first send of a batch to the acknowledgement of all of it             |
| batches fetched                     | Polls that returned records. The step waits up to 90 s for the next one        |
| fetch ms p50, p95, p99, max         | Between one batch arriving at the consumer and the next. The first includes connecting |
| wrong values                        | Values whose checksum did not match                                            |
| puts, gets and their `s` columns    | See [store call columns](#store-call-columns)                                  |
| the rest                            | See [filter counter columns](#filter-counter-columns)                          |

The step stops with an exception if values above the threshold were not offloaded.

### Consumers lagging at once

| Column                          | Definition                                                                         |
|---------------------------------|------------------------------------------------------------------------------------|
| consumers                       | Consumers started together                                                         |
| caught up                       | Consumers that read the whole backlog                                              |
| records restored                | Records read by all consumers                                                      |
| wrong values                    | Values whose checksum did not match                                                |
| MiB/s, all consumers            | Restored value bytes over the duration of the step                                 |
| seconds to catch up, slowest    | Longest time of the consumers that caught up                                       |
| ms between polls with records   | Gap between one non-empty poll and the next, over all consumers                    |
| consumer errors                 | Exceptions thrown by `poll`                                                        |
| gets and their `s` columns      | See [store call columns](#store-call-columns)                                      |
| netty pooled memory peak (MiB)  | Largest sample of the Netty allocators' memory                                     |
| proxy stayed up                 | `yes`; `unknown: counters lost` if the last probe failed; `no: counters lost` after 3 failed probes in a row |

A proxy that does not answer makes the counter columns `-`.

### Steady load

| Column                              | Definition                                                                 |
|-------------------------------------|----------------------------------------------------------------------------|
| batch shape                         | `STEADY_SHAPE`                                                             |
| batches/s asked, acknowledged       | The configured rate, and acknowledged batches over the producing time      |
| MiB/s acknowledged                  | Acknowledged value bytes over the producing time                           |
| batches ok, batches failed          | As for latency per batch                                                   |
| producer retries                    | `record-retry-total` of all producers                                      |
| produce ms                          | As for latency per batch                                                   |
| batches consumed, all consumers     | Complete batches received, summed over the consumers                       |
| end-to-end ms                       | From the send of a batch to the arrival of its last record at a consumer   |
| wrong values                        | Values whose checksum did not match                                        |

Consumers are given up to 60 s after the producers stop to receive the rest.

### Store call columns

| Column             | Definition                                                                                            |
|--------------------|-------------------------------------------------------------------------------------------------------|
| puts, gets         | Store calls made during the step, successful or not                                                   |
| put s p50, p99     | Interpolated within the histogram's buckets, in seconds. `get s` likewise                             |
| put s bound        | Smallest bucket that held every call, or `> 15.00` if a call took longer than the largest bucket      |

The buckets end at 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, and 15 s. A call's time includes the wait for
credentials and every attempt of the SDK.

### Filter counter columns

Each is the gain of a counter during the step, summed over its tags.

| Column                          | Source                                                        | Meaning                                                  |
|---------------------------------|---------------------------------------------------------------|----------------------------------------------------------|
| produce requests failed         | `claim_check_produce_requests_failed_total`                   | Requests the filter failed                               |
| fetch partitions failed         | `claim_check_fetch_partitions_failed_total`                   | Partitions of responses the filter failed                |
| cut: fetch limit                | `claim_check_fetch_partitions_cut_total{cause="fetch_limit"}` | The response was full. Expected with a backlog           |
| cut: time limit                 | `claim_check_fetch_partitions_cut_total{cause="time_limit"}`  | A batch was not restored within the budget               |
| downloads timed out             | `claim_check_fetch_downloads_timed_out_total`                 | Downloads that did not finish within the budget          |
| failed store calls              | `claim_check_store_call_duration_seconds_count`               | Calls with an `outcome` other than `success`             |
| store calls timed out           | the same, `outcome="timeout"`                                 | Those of them that ran out of time                       |
| credential lookups rejected     | `claim_check_credential_lookups_rejected_total`               | Lookups the store refused to queue                       |

### Proxy heap

One row for each step: `batch`, `lagging-backlog`, `lagging-{count}`, `steady`, and `after-restart`. A row covers the
proxy process that was running when it was written.

| Column                        | Definition                                                                              |
|-------------------------------|-----------------------------------------------------------------------------------------|
| peak heap before a GC (MiB)   | Largest occupancy when a pause started                                                  |
| peak after a GC (MiB)         | Largest occupancy after a pause. It includes garbage that the collection did not reach  |
| peak after a full GC (MiB)    | Largest occupancy after a full collection: what was live. `-` without one               |
| GCs, full GCs                 | Number of pauses, and of full ones                                                      |
| time in GC pauses             | Total pause time over the life of the process                                           |
| container memory peak (MiB)   | Heap, direct buffers, and the rest of the JVM                                           |
| proxy at the end              | Container status, exit code, and `OOMKilled`. `exit=3` is an `OutOfMemoryError`         |

### First use after a restart

| Column                                  | Definition                                                                 |
|-----------------------------------------|----------------------------------------------------------------------------|
| run                                     | Number of the run, from 1 to `FIRST_USE_RUNS`                              |
| cold large produce ms                   | One large record through a new producer, right after the restart           |
| warm large produce ms                   | The same again, through another new producer                               |
| first use ms                            | Cold minus warm                                                            |
| small records ms, median outside        | Median latency of the small records outside the window of the cold produce |
| small records ms, max during cold       | Largest latency of a small record that overlaps that window, plus 500 ms on each side |

Small records are sent every 20 ms, and are 100 bytes or the threshold if that is lower.

### Start-up and shutdown

| Column                                       | Definition                                                         |
|----------------------------------------------|--------------------------------------------------------------------|
| stop                                         | `idle-{run}` for a proxy without load, `under-load` for the other  |
| container start to proxy started (s)         | Until the log line `Kroxylicious is started`                       |
| stop signal to shut down completed (s)       | From `Shutting down` to `Shut down completed`                      |
| exit code                                    | `143` is a stop by signal. `137` means the process was killed      |

### Clients across a proxy restart

| Column                              | Definition                                                     |
|-------------------------------------|----------------------------------------------------------------|
| records sent, acknowledged          | What the producer sent, and what the broker acknowledged       |
| given up by the producer            | Records whose send failed for good                             |
| producer retries                    | `record-retry-total`                                           |
| produce ms                          | From a record's send to its acknowledgement                    |
| acknowledged records read back      | Acknowledged offsets found afterwards                          |
| wrong values                        | Values read back whose checksum did not match                  |
| producer errors                     | Exception types and their counts                               |

### Plan

`plan` prints, for each step and in total: PUT requests, GET requests, GiB uploaded and stored, and GiB downloaded. It
is the least a run causes. Retries, cuts that download a value again, and repeated runs add to it.

## Accepted-risk figures

`deploy/kind/measure-first-use.sh` prints one row for each run.

| Column                          | Definition                                                                        |
|---------------------------------|-----------------------------------------------------------------------------------|
| `cold_large_ms`                 | Latency of one large record after a restart                                       |
| `warm_large_ms`                 | Latency of the same record again                                                  |
| `first_use_ms`                  | Cold minus warm                                                                   |
| `load_median_max_ms`            | Median of the maximum latencies of the 100 ms reporting windows outside the cold produce |
| `load_max_during_first_use_ms`  | Largest maximum of the windows around the cold produce                            |

Its baseline is a median of window **maxima**. The harness's `small records ms, median outside` is a median of single
records, so it is lower for the same proxy.

The other two measurements are read by hand:

| Figure                  | Source                                                                 |
|-------------------------|------------------------------------------------------------------------|
| Regions first used      | Log lines `Created AWS clients for region=`                            |
| Providers built         | Log lines `Created assume-role credentials provider`                   |
| Proxy stop time         | `Shutting down` to `Shut down completed` in the pod's log              |
| Pod removal time        | Time for `kubectl delete pod --wait=true`                              |
| What clients saw        | The performance producer's warnings and per-second maximum latency     |

## Result files

Each invocation writes `build/loadtest/results/{run}/`. `RUN_ID` names the run and defaults to the time.

| File                        | Content                                                               |
|-----------------------------|-----------------------------------------------------------------------|
| `summary.md`                | Store, delay, revision, proxy limits, host, and every table           |
| `config/proxy-config.yaml`  | The proxy configuration of the run                                    |
| `config/mappings.yaml`      | The storage mapping of the run. It names the bucket, role, and external ID |
| `proxy-{step}.log`          | Proxy log of a heap row                                               |
| `proxy-stop-{step}.log`     | Timestamped proxy log of a stop                                       |
