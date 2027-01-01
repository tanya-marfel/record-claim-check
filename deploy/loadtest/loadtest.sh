#!/bin/sh
set -eu

repository_root=$(cd "$(dirname "$0")/../.." && pwd)
harness=$repository_root/deploy/loadtest

usage() {
    cat >&2 <<'USAGE'
usage: deploy/loadtest/loadtest.sh ENV_FILE COMMAND

  plan       print what the configured steps send to the store, and start nothing else
  batch      latency of one batch at a time, for each batch shape
  lagging    proxy heap with many consumers catching up at once
  steady     end-to-end latency and failures at a steady rate
  lifecycle  start-up, first use, and shutdown under load
  all        plan, batch, lagging, steady, and lifecycle
  down       remove the containers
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
    plan | batch | lagging | steady | lifecycle | all | down) ;;
    *) usage ;;
esac
[ -f "$env_file" ] || fail "no env file at $env_file"
env_file=$(cd "$(dirname "$env_file")" && pwd)/$(basename "$env_file")

set -a
. "$env_file"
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

STORE=${STORE:-aws}
case "$STORE" in
    aws | localstack) ;;
    *) fail "STORE must be aws or localstack, not '$STORE'" ;;
esac
KEY_PREFIX=${KEY_PREFIX:-claim-checks/loadtest/}
THRESHOLD_BYTES=${THRESHOLD_BYTES:-1048576}
require_only BUCKET_NAME 'a-z0-9.-'
require_only BUCKET_REGION 'a-z0-9-'
require_only ROLE_ARN 'A-Za-z0-9_+=,.@:/-'
require_only KEY_PREFIX 'A-Za-z0-9_./-'
require_only THRESHOLD_BYTES '0-9'
case "$THRESHOLD_BYTES" in 0*) fail "THRESHOLD_BYTES must be a positive whole number" ;; esac
[ -z "${EXTERNAL_ID:-}" ] || require_only EXTERNAL_ID 'A-Za-z0-9_+=,.@:/-'
export S3_DELAY_MILLIS="${S3_DELAY_MILLIS:-0}"
require_only S3_DELAY_MILLIS '0-9'
[ "${#S3_DELAY_MILLIS}" -le 5 ] && [ "$S3_DELAY_MILLIS" -le 60000 ] || fail "S3_DELAY_MILLIS must be at most 60000"
[ "$STORE" = localstack ] || [ "$S3_DELAY_MILLIS" -eq 0 ] ||
    fail "S3_DELAY_MILLIS needs STORE=localstack: a run against AWS takes no added delay"

export PROXY_IMAGE="${PROXY_IMAGE:-claim-check-proxy:loadtest}"
export PROXY_CPUS="${PROXY_CPUS:-2}"
export PROXY_MEMORY="${PROXY_MEMORY:-4g}"
export LOADGEN_HEAP="${LOADGEN_HEAP:-8g}"
export PROXY_JAVA_OPTIONS="${PROXY_HEAP:+-Xmx$PROXY_HEAP }-Xlog:gc:stdout:uptime ${PROXY_EXTRA_JAVA_OPTIONS:-}"
export RUN_ID="${RUN_ID:-$(date +%Y%m%d-%H%M%S)}"
export RESULTS_DIR="${RESULTS_ROOT:-$repository_root/build/loadtest/results}/$RUN_ID"
export CONFIG_DIR="$RESULTS_DIR/config"
export JAR_DIR="${JAR_DIR:-$repository_root/build/loadtest/lib}"
export LOADTEST_ENV_FILE="$env_file"
export HOST_UID="$(id -u)"
export HOST_GID="$(id -g)"

compose() {
    if [ "$STORE" = localstack ]; then
        docker compose --file "$harness/compose.yaml" --file "$harness/compose.localstack.yaml" "$@"
    else
        docker compose --file "$harness/compose.yaml" "$@"
    fi
}

if [ "$command" = down ]; then
    compose --profile tools down --volumes --remove-orphans
    exit 0
fi

loadgen() {
    compose run --rm --no-TTY loadgen "$@" </dev/null
}

build() {
    [ "${SKIP_BUILD:-false}" = true ] && return 0
    "$repository_root/gradlew" --project-dir "$repository_root" --quiet loadTestJar
    [ "$command" = plan ] || "$repository_root/deploy/docker/build-image.sh" "$PROXY_IMAGE"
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
CONFIG
        for setting in "maxValueBytes ${MAX_VALUE_BYTES:-}" "maxFetchRestoredBytes ${MAX_FETCH_RESTORED_BYTES:-}" \
            "maxFetchRestoredRecords ${MAX_FETCH_RESTORED_RECORDS:-}"; do
            set -- $setting
            [ $# -eq 1 ] || echo "      $1: $2"
        done
        if [ "$STORE" = localstack ]; then
            store_host=localstack
            [ "$S3_DELAY_MILLIS" -eq 0 ] || store_host=store-delay
            cat <<CONFIG
      objectStoreConfig:
        endpointOverride: http://$store_host:4566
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
            echo "- **artificial S3 delay: $S3_DELAY_MILLIS ms added to each request to LocalStack. Not a measurement of S3.**"
        fi
        echo "- revision: $(git -C "$repository_root" describe --always --dirty 2>/dev/null || echo unknown)"
        echo "- proxy: image $PROXY_IMAGE, cpus $PROXY_CPUS, memory $PROXY_MEMORY, heap ${PROXY_HEAP:-the image default}"
        echo "- host: $(uname -sm), $(docker info --format '{{.NCPU}} CPUs, {{.MemTotal}} bytes of memory')"
    } >"$RESULTS_DIR/summary.md"
}

prepare() {
    mkdir -p "$RESULTS_DIR"
    build
    [ -f "$JAR_DIR/load-generator.jar" ] || fail "no load generator at $JAR_DIR: run without SKIP_BUILD=true"
    write_proxy_config
    record_environment
    echo "results: $RESULTS_DIR"
}

start_dependencies() {
    if [ "$STORE" = localstack ]; then
        compose up --detach --wait kafka localstack
        [ "$S3_DELAY_MILLIS" -eq 0 ] || compose up --detach --wait --force-recreate --no-deps store-delay
    else
        compose up --detach --wait kafka
    fi
}

start_fresh_proxy() {
    compose rm --stop --force proxy >/dev/null 2>&1 || true
    compose up --detach --no-deps proxy
    loadgen wait-live
}

proxy_container() {
    compose ps --all --quiet proxy
}

report_proxy_heap() {
    step=$1
    container=$(proxy_container)
    started_at=$(docker inspect --format '{{.State.StartedAt}}' "$container")
    docker logs --since "$started_at" "$container" >"$RESULTS_DIR/proxy-$step.log" 2>&1
    measured_until=$(docker exec "$container" date -u +%Y-%m-%dT%H:%M:%S.%NZ 2>/dev/null) ||
        measured_until=$(docker inspect --format '{{.State.FinishedAt}}' "$container")
    peak=$(docker exec "$container" cat /sys/fs/cgroup/memory.peak 2>/dev/null) || peak=unknown
    state=$(docker inspect --format '{{.State.Status}} exit={{.State.ExitCode}} oomKilled={{.State.OOMKilled}}' "$container")
    loadgen heap-report "$step" "/results/proxy-$step.log" "$peak" "$state" "$started_at" "$measured_until"
}

report_proxy_stop() {
    step=$1
    container=$(proxy_container)
    docker stop -t "${GRACE_SECONDS:-30}" "$container" >/dev/null
    docker logs --timestamps "$container" >"$RESULTS_DIR/proxy-stop-$step.log" 2>&1
    started_at=$(docker inspect --format '{{.State.StartedAt}}' "$container")
    exit_code=$(docker inspect --format '{{.State.ExitCode}}' "$container")
    loadgen lifecycle-report "$step" "/results/proxy-stop-$step.log" "$started_at" "$exit_code"
}

run_and_report_heap() {
    step=$1
    shift
    if loadgen "$@"; then
        report_proxy_heap "$step"
    else
        report_proxy_heap "$step"
        fail "step $step did not finish: see $RESULTS_DIR/proxy-$step.log"
    fi
}

measure_batch() {
    start_fresh_proxy
    run_and_report_heap batch batch
}

measure_lagging() {
    start_fresh_proxy
    run_and_report_heap lagging-backlog lag-backlog
    for consumers in ${LAG_CONSUMERS:-1 5 10 25 50}; do
        start_fresh_proxy
        run_and_report_heap "lagging-$consumers" lag-consume "$consumers"
    done
}

measure_steady() {
    start_fresh_proxy
    run_and_report_heap steady steady
}

measure_lifecycle() {
    run=1
    while [ "$run" -le "${FIRST_USE_RUNS:-5}" ]; do
        start_fresh_proxy
        loadgen first-use "$run"
        report_proxy_stop "idle-$run"
        run=$((run + 1))
    done

    start_fresh_proxy
    loadgen shutdown-load &
    load=$!
    sleep $((${SHUTDOWN_SECONDS:-60} / 3))
    report_proxy_stop under-load
    compose start proxy
    wait "$load" || fail "the load across the restart did not finish"
    report_proxy_heap after-restart
}

prepare
if [ "$command" = plan ]; then
    loadgen plan
    exit 0
fi
[ "$command" != all ] || loadgen plan
start_dependencies
case "$command" in
    batch) measure_batch ;;
    lagging) measure_lagging ;;
    steady) measure_steady ;;
    lifecycle) measure_lifecycle ;;
    all)
        measure_batch
        measure_lagging
        measure_steady
        measure_lifecycle
        ;;
esac
[ "$STORE" != aws ] || echo "The values uploaded to s3://$BUCKET_NAME/$KEY_PREFIX stay until you delete them: see the runbook."
echo "DONE: $RESULTS_DIR/summary.md"
