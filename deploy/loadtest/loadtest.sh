#!/bin/sh
set -eu

repository_root=$(cd "$(dirname "$0")/../.." && pwd)
harness=$repository_root/deploy/loadtest

usage() {
    cat >&2 <<'USAGE'
usage: deploy/loadtest/loadtest.sh ENV_FILE COMMAND

  batch     produce and fetch one batch at a time, for each batch shape
  lagging   proxy heap with many consumers catching up at once
  steady    produce at a fixed rate with consumers that keep up
  all       batch, lagging, and steady
  down      remove the containers
USAGE
    exit 2
}

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

[ $# -eq 2 ] || usage
env_file=$1
command=$2
case "$command" in
    batch | lagging | steady | all | down) ;;
    *) usage ;;
esac
if [ "$command" = down ]; then
    cd /
    exec docker compose --project-name claim-check-loadtest down --volumes --remove-orphans
fi
[ -f "$env_file" ] || fail "no env file at $env_file"
env_file=$(cd "$(dirname "$env_file")" && pwd)/$(basename "$env_file")

set -a
. "$env_file"

: "${STORE=aws}"
: "${KEY_PREFIX=claim-checks/loadtest/}"
: "${THRESHOLD_BYTES=1048576}"
: "${S3_DELAY_MILLIS=0}"
: "${PROXY_IMAGE=claim-check-proxy:loadtest}"
: "${PROXY_CPUS=2}"
: "${PROXY_MEMORY=4g}"
: "${PRODUCER_HEAP=1g}"
: "${CONSUMER_HEAP=256m}"
: "${CONSUMER_TIMEOUT_MILLIS=60000}"
: "${BATCH_SHAPES=1x1048577 8x1048577 32x2097152 4x16777216 48x2097152}"
: "${BATCH_SAMPLES=30}"
: "${LAG_CONSUMERS=1 5 10 25 50}"
: "${LAG_SHAPE=4x2097152}"
: "${LAG_PARTITIONS=12}"
: "${LAG_BACKLOG_MIB=1024}"
: "${LAG_TIMEOUT_SECONDS=600}"
: "${STEADY_SHAPE=4x2097152}"
: "${STEADY_BATCHES_PER_SECOND=2}"
: "${STEADY_SECONDS=600}"
: "${STEADY_PRODUCERS=4}"
: "${STEADY_CONSUMERS=1}"
: "${STEADY_PARTITIONS=12}"
: "${GRAFANA_PORT=3000}"
set +a

require_only() {
    name=$1
    allowed=$2
    eval "value=\${$name:-}"
    [ -n "$value" ] || fail "$name is not set in $env_file"
    case "$value" in
        *[!$allowed]*) fail "$name has a character that is not allowed in it" ;;
    esac
}

require_positive() {
    require_only "$1" '0-9'
    eval "value=\$$1"
    case "$value" in 0*) fail "$1 must be a positive whole number" ;; esac
}

require_listed() {
    eval "value=\${$1:-}"
    set -- "$1" $value
    [ $# -gt 1 ] || fail "$1 lists nothing"
}

require_offloaded_shape() {
    case "$2" in
        *x*x* | x* | *x | 0* | *x0*) fail "$1 must be {records}x{bytes}, not '$2'" ;;
        *x*) ;;
        *) fail "$1 must be {records}x{bytes}, not '$2'" ;;
    esac
    [ "${2#*x}" -gt "$THRESHOLD_BYTES" ] ||
        fail "$1 has values of ${2#*x} bytes, which are not offloaded with THRESHOLD_BYTES=$THRESHOLD_BYTES"
    largest=${MAX_VALUE_BYTES:-16777216}
    [ "${2#*x}" -le "$largest" ] ||
        fail "$1 has values of ${2#*x} bytes, which the filter rejects with MAX_VALUE_BYTES=$largest"
}

for setting in PROXY_IMAGE PROXY_CPUS PROXY_MEMORY PROXY_HEAP PRODUCER_HEAP CONSUMER_HEAP GRAFANA_PORT \
    MAX_VALUE_BYTES MAX_FETCH_RESTORED_BYTES MAX_FETCH_RESTORED_RECORDS; do
    eval "value=\${$setting-unset}"
    [ -n "$value" ] || fail "$setting is empty: remove the line to use its default"
done
case "$STORE" in
    aws | localstack) ;;
    *) fail "STORE must be aws or localstack, not '$STORE'" ;;
esac
require_only BUCKET_NAME 'a-z0-9.-'
require_only BUCKET_REGION 'a-z0-9-'
require_only ROLE_ARN 'A-Za-z0-9_+=,.@:/-'
require_only KEY_PREFIX 'A-Za-z0-9_./-'
[ -z "${EXTERNAL_ID:-}" ] || require_only EXTERNAL_ID 'A-Za-z0-9_+=,.@:/-'
for number in THRESHOLD_BYTES CONSUMER_TIMEOUT_MILLIS BATCH_SAMPLES LAG_PARTITIONS LAG_BACKLOG_MIB LAG_TIMEOUT_SECONDS \
    STEADY_BATCHES_PER_SECOND STEADY_SECONDS STEADY_PRODUCERS STEADY_CONSUMERS STEADY_PARTITIONS; do
    require_positive "$number"
done
[ "$THRESHOLD_BYTES" -ge 1024 ] ||
    fail "THRESHOLD_BYTES must be at least 1024: the consumer tool cannot size smaller values"
require_only BATCH_SHAPES '0-9x '
require_only LAG_SHAPE '0-9x'
require_only STEADY_SHAPE '0-9x'
require_only LAG_CONSUMERS '0-9 '
for limit in MAX_VALUE_BYTES MAX_FETCH_RESTORED_BYTES MAX_FETCH_RESTORED_RECORDS; do
    eval "value=\${$limit:-}"
    [ -z "$value" ] || require_positive "$limit"
done
require_listed BATCH_SHAPES
require_listed LAG_CONSUMERS
for consumers in $LAG_CONSUMERS; do
    case "$consumers" in 0*) fail "LAG_CONSUMERS must list positive whole numbers" ;; esac
done
for shape in $BATCH_SHAPES; do
    require_offloaded_shape BATCH_SHAPES "$shape"
done
require_offloaded_shape LAG_SHAPE "$LAG_SHAPE"
require_offloaded_shape STEADY_SHAPE "$STEADY_SHAPE"
require_only S3_DELAY_MILLIS '0-9'
[ "${#S3_DELAY_MILLIS}" -le 5 ] && [ "$S3_DELAY_MILLIS" -le 60000 ] || fail "S3_DELAY_MILLIS must be at most 60000"
[ "$STORE" = localstack ] || [ "$S3_DELAY_MILLIS" -eq 0 ] ||
    fail "S3_DELAY_MILLIS needs STORE=localstack: a run against AWS takes no added delay"

export PROXY_JAVA_OPTIONS="${PROXY_HEAP:+-Xmx$PROXY_HEAP }-Xlog:gc:stdout:uptime ${PROXY_EXTRA_JAVA_OPTIONS:-}"
export RUN_ID="${RUN_ID:-$(date +%Y%m%d-%H%M%S)}"
export RESULTS_DIR="${RESULTS_ROOT:-$repository_root/build/loadtest/results}/$RUN_ID"
export CONFIG_DIR="$RESULTS_DIR/config"
export HOST_UID="$(id -u)"
export HOST_GID="$(id -g)"

compose() {
    if [ "$STORE" = localstack ]; then
        docker compose --file "$harness/compose.yaml" --file "$harness/compose.localstack.yaml" "$@"
    else
        docker compose --file "$harness/compose.yaml" "$@"
    fi
}

client() {
    compose exec -T client sh /loadtest/client.sh "$@" </dev/null &
    wait "$!"
}

stop_load() {
    trap '' INT TERM HUP
    echo "interrupted: stopping the load in the client container" >&2
    compose kill client >/dev/null 2>&1 ||
        echo "the load could not be stopped: run the down command" >&2
    exit 130
}

write_proxy_config() {
    mkdir -p "$CONFIG_DIR"
    {
        cat <<CONFIG
management:
  endpoints:
    prometheus: {}
clusterDefinitions:
  - name: kafka
    bootstrapServers: kafka:9092
virtualClusters:
  - name: claim-check
    target:
      cluster: kafka
    gateways:
      - name: plaintext
        portIdentifiesNode:
          bootstrapAddress: 0.0.0.0:9192
          advertisedBrokerAddressPattern: proxy
    logNetwork: false
    logFrames: false
filterDefinitions:
  - name: claim-check
    type: ClaimCheck
    config:
      mappingSource: FileMappingSource
      mappingSourceConfig:
        path: /etc/claim-check/mappings.yaml
      objectStore: S3ObjectStore
      topicOwnership:
        - namespace: loadtest
          topics: ["loadtest.*"]
      thresholdBytes: $THRESHOLD_BYTES
CONFIG
        for setting in "maxValueBytes ${MAX_VALUE_BYTES:-}" "maxFetchRestoredBytes ${MAX_FETCH_RESTORED_BYTES:-}" \
            "maxFetchRestoredRecords ${MAX_FETCH_RESTORED_RECORDS:-}"; do
            set -- $setting
            [ $# -eq 1 ] || echo "      $1: $2"
        done
        if [ "$STORE" = localstack ]; then
            cat <<CONFIG
      objectStoreConfig:
        endpointOverride: http://toxiproxy:4566
        pathStyleAccess: true
        allowPlaintextEndpoint: true
CONFIG
        fi
        cat <<CONFIG
defaultFilters:
  - claim-check
CONFIG
    } >"$CONFIG_DIR/proxy-config.yaml"

    external_id_line=
    [ -z "${EXTERNAL_ID:-}" ] || external_id_line="externalId: \"$EXTERNAL_ID\""
    cat >"$CONFIG_DIR/mappings.yaml" <<MAPPINGS
- apiVersion: claimcheck.example.com/v1alpha1
  kind: StorageMapping
  metadata:
    name: loadtest
    namespace: loadtest
  spec:
    topics: ["loadtest.*"]
    bucketName: "$BUCKET_NAME"
    region: "$BUCKET_REGION"
    roleArn: "$ROLE_ARN"
    $external_id_line
    keyPrefix: "$KEY_PREFIX"
    thresholdBytes: $THRESHOLD_BYTES
MAPPINGS
    chmod a+r "$CONFIG_DIR/proxy-config.yaml" "$CONFIG_DIR/mappings.yaml"
}

record_environment() {
    {
        echo "# Load test $RUN_ID"
        echo
        echo "- store: $STORE, bucket region $BUCKET_REGION"
        if [ "$S3_DELAY_MILLIS" -eq 0 ]; then
            echo "- artificial S3 delay: none"
        else
            echo "- **artificial S3 delay: $S3_DELAY_MILLIS ms on each response from LocalStack. Not a measurement of S3.**"
        fi
        echo "- revision: $(git -C "$repository_root" describe --always --dirty 2>/dev/null || echo unknown)"
        echo "- proxy: image $PROXY_IMAGE, cpus $PROXY_CPUS, memory $PROXY_MEMORY, heap ${PROXY_HEAP:-the image default}"
        echo "- host: $(uname -sm), $(docker info --format '{{.NCPU}} CPUs, {{.MemTotal}} bytes of memory')"
    } >"$RESULTS_DIR/summary.md"
}

start_dependencies() {
    if [ "$STORE" = localstack ]; then
        compose up --detach --wait kafka localstack
        compose up --detach --wait --force-recreate toxiproxy
        [ "$S3_DELAY_MILLIS" -eq 0 ] || compose exec -T toxiproxy \
            /toxiproxy-cli toxic add --type latency --attribute "latency=$S3_DELAY_MILLIS" store
    else
        compose up --detach --wait kafka
    fi
    compose up --detach --force-recreate client
    compose up --detach prometheus grafana
}

start_fresh_proxy() {
    compose rm --stop --force proxy >/dev/null 2>&1 || true
    compose up --detach --no-deps proxy
    client wait-live || fail "see: docker compose --project-name claim-check-loadtest logs proxy"
}

report_proxy_heap() {
    container=$(compose ps --all --quiet proxy)
    log=$RESULTS_DIR/proxy-$1.log
    docker logs "$container" >"$log" 2>&1
    state=$(docker inspect --format '{{.State.Status}}, exit code {{.State.ExitCode}}, OOM killed {{.State.OOMKilled}}' \
        "$container")
    peak=$(docker exec "$container" cat /sys/fs/cgroup/memory.peak 2>/dev/null) || peak=unknown
    uptime=$(docker exec "$container" \
        timeout -k 5 15 sh -c 'jcmd "$(jcmd -l | awk "/kroxylicious/ { print \$1; exit }")" VM.uptime' 2>/dev/null |
        awk '$2 == "s" { print $1 }') || uptime=
    echo "- proxy: $state, peak container memory $peak bytes"
    awk -v uptime="$uptime" '
        /Pause/ && match($0, /->[0-9]+M\(/) {
            after = substr($0, RSTART + 2, RLENGTH - 4) + 0
            if (after > peak) peak = after
            millis = $NF
            sub(/ms$/, "", millis)
            paused += millis
            pauses++
        }
        /java\.lang\.OutOfMemoryError/ { exhausted = 1 }
        END {
            if (exhausted) print "- **the proxy ran out of heap**"
            if (pauses) printf "- peak heap after a GC: %d MiB\n", peak
            else print "- peak heap after a GC: unknown, no GC pause was logged"
            printf "- GC pauses: %d, %.1f ms", pauses, paused
            if (uptime > 0) printf ", %.2f%% of %d s up\n", paused / (uptime * 10), uptime
            else printf ", share unknown\n"
        }' "$log"
}

report_filter_counters() {
    metrics=$RESULTS_DIR/metrics-$1.prom
    if client metrics >"$metrics" 2>/dev/null; then
        echo
        echo '```'
        grep '^claim_check_' "$metrics" | grep -v -e '_bucket' -e '_sum' -e ' 0$' -e ' 0\.0$' ||
            echo "no claim check counter above zero"
        echo '```'
    else
        echo "- filter counters: unavailable, the proxy did not answer"
    fi
}

measure() {
    step=$1
    shift
    finished=true
    client "$@" >"$RESULTS_DIR/$step.txt" || finished=false
    {
        echo
        echo "## $step"
        echo
        cat "$RESULTS_DIR/$step.txt"
    } | tee -a "$RESULTS_DIR/summary.md"
    {
        report_proxy_heap "$step"
        report_filter_counters "$step"
    } >"$RESULTS_DIR/$step.report"
    tee -a "$RESULTS_DIR/summary.md" <"$RESULTS_DIR/$step.report"
    [ "$finished" = true ] || fail "step $step did not finish: see $RESULTS_DIR/proxy-$step.log"
}

measure_batch() {
    for shape in $BATCH_SHAPES; do
        start_fresh_proxy
        client warm-up
        measure "batch-$shape" batch "$shape"
    done
}

measure_lagging() {
    start_fresh_proxy
    measure lagging-backlog backlog
    for consumers in $LAG_CONSUMERS; do
        start_fresh_proxy
        measure "lagging-$consumers" lag "$consumers"
    done
}

measure_steady() {
    start_fresh_proxy
    client warm-up
    measure steady steady
}

trap stop_load INT TERM HUP
mkdir -p "$RESULTS_DIR/raw"
[ "${SKIP_BUILD:-false}" = true ] || "$repository_root/deploy/docker/build-image.sh" "$PROXY_IMAGE"
write_proxy_config
record_environment
echo "results: $RESULTS_DIR"
start_dependencies
echo "graphs: http://127.0.0.1:$GRAFANA_PORT"
case "$command" in
    batch) measure_batch ;;
    lagging) measure_lagging ;;
    steady) measure_steady ;;
    all)
        measure_batch
        measure_lagging
        measure_steady
        ;;
esac
[ "$STORE" != aws ] || echo "The values uploaded to s3://$BUCKET_NAME/$KEY_PREFIX stay until you delete them: see the runbook."
echo "DONE: $RESULTS_DIR/summary.md"
