#!/bin/sh
set -eu

repository_root=$(cd "$(dirname "$0")/../.." && pwd)
cluster=${CLUSTER_NAME:-claim-check}
namespace=${NAMESPACE:-claim-check}
context=${KUBE_CONTEXT:-kind-$cluster}
tools_deployment=${TOOLS_DEPLOYMENT:-kafka}
proxy_deployment=${PROXY_DEPLOYMENT:-claim-check-proxy}
proxy_selector=${PROXY_SELECTOR:-app.kubernetes.io/name=claim-check-proxy}
proxy_bootstrap=${PROXY_BOOTSTRAP:-claim-check-proxy:9192}
broker_bootstrap=${BROKER_BOOTSTRAP:-kafka:9092}
small_bytes=${SMALL_BYTES:-100}
large_bytes=${LARGE_BYTES:-5000}
runs=${RUNS:-5}

KUBECONFIG=${KUBECONFIG_FILE:-$repository_root/build/kind/kubeconfig}
export KUBECONFIG

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

require_positive_whole_number() {
    case "$2" in
        '' | 0* | *[!0-9]*) fail "$1 must be a positive whole number without leading zeros, not '$2'" ;;
    esac
}

require_positive_whole_number SMALL_BYTES "$small_bytes"
require_positive_whole_number LARGE_BYTES "$large_bytes"
require_positive_whole_number RUNS "$runs"

request_headroom_bytes=1048576
default_buffer_memory_bytes=33554432
max_request_size=$((large_bytes + request_headroom_bytes))
buffer_memory=$((max_request_size * 2))
[ "$buffer_memory" -ge "$default_buffer_memory_bytes" ] || buffer_memory=$default_buffer_memory_bytes

in_cluster() {
    kubectl --kubeconfig "$KUBECONFIG" --context "$context" --namespace "$namespace" "$@"
}

proxy_deployment_field() {
    in_cluster get "deployment/$proxy_deployment" -o jsonpath="$1"
}

in_tools_pod() {
    in_cluster exec -i "deploy/$tools_deployment" -- "$@"
}

measure_in_tools_pod() {
    in_tools_pod env PROXY="$proxy_bootstrap" BROKER="$broker_bootstrap" SMALL="$small_bytes" LARGE="$large_bytes" \
        MAX_REQUEST_SIZE="$max_request_size" BUFFER_MEMORY="$buffer_memory" TOPIC="$1" sh -s <<'POD_SCRIPT'
set -eu
bin=/opt/kafka/bin
load_file=/tmp/first-use-load.txt
load_status_file=/tmp/first-use-load.status
load_records=1500
load_pid=

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

now_ms() {
    date +%s%N | cut -b1-13
}

produce() {
    "$bin/kafka-producer-perf-test.sh" --bootstrap-server "$PROXY" --topic "$1" --num-records "$2" \
        --record-size "$3" --throughput "$4" --reporting-interval 100 \
        --command-property acks=all max.request.size="$MAX_REQUEST_SIZE" buffer.memory="$BUFFER_MEMORY" 2>&1
}

create_topic() {
    "$bin/kafka-topics.sh" --bootstrap-server "$BROKER" --create --topic "$1" --partitions 1 --replication-factor 1 >/dev/null
}

delete_topic() {
    "$bin/kafka-topics.sh" --bootstrap-server "$BROKER" --delete --topic "$1" >/dev/null 2>&1 || true
}

stop_the_load_and_remove_what_this_run_created() {
    pkill -f -- "--topic $TOPIC.load" 2>/dev/null || true
    [ -z "$load_pid" ] || wait "$load_pid" 2>/dev/null || true
    rm -f "$load_file" "$load_status_file"
    delete_topic "$TOPIC"
    delete_topic "$TOPIC.load"
}

one_record_latency_ms() {
    output=$(produce "$1" 1 "$LARGE" -1) || fail "the producer exited with an error; its last line was: $(printf '%s\n' "$output" | tail -1)"
    printf '%s\n' "$output" | tail -1 | awk -F, '
        $1 == "1 records sent" && $3 ~ /^ *[0-9.]+ ms avg latency$/ { gsub(/[^0-9.]/, "", $3); print $3; found = 1 }
        END { exit !found }' ||
        fail "the producer did not report one record sent; its last line was: $(printf '%s\n' "$output" | tail -1)"
}

trap stop_the_load_and_remove_what_this_run_created EXIT
trap 'exit 1' HUP INT TERM

create_topic "$TOPIC"
create_topic "$TOPIC.load"

rm -f "$load_status_file"
{ load_status=0; produce "$TOPIC.load" "$load_records" "$SMALL" 50 || load_status=$?; echo "$load_status" >"$load_status_file"; } |
    while IFS= read -r line; do printf '%s %s\n' "$(now_ms)" "$line"; done >"$load_file" &
load_pid=$!
sleep 10

cold_start=$(now_ms)
cold=$(one_record_latency_ms "$TOPIC")
cold_end=$(now_ms)
warm=$(one_record_latency_ms "$TOPIC")
wait "$load_pid"
load_status=$(cat "$load_status_file" 2>/dev/null) || fail "the background load did not record how its producer ended"
[ "$load_status" = 0 ] || fail "the background load producer exited with status $load_status, so a stall could not be seen"

awk -v start="$cold_start" -v end="$cold_end" -v cold="$cold" -v warm="$warm" -v load_records="$load_records" '
    function die(message) {
        print "FAIL: " message > "/dev/stderr"
        exit 1
    }
    / ms 50th/ {
        if ($2 == load_records) complete = 1
        next
    }
    / ms max latency/ {
        match($0, /[0-9.]+ ms max latency/)
        max = substr($0, RSTART, RLENGTH) + 0
        reported++
        if ($1 >= start - 500 && $1 <= end + 500) {
            inside++
            if (max > during) during = max
        }
        else {
            outside[++n] = max
        }
    }
    END {
        if (reported == 0) die("the background load reported no latency, so a stall could not be seen")
        if (inside == 0) die("the background load reported no latency while the first large produce ran, so a stall could not be seen")
        if (n == 0) die("the background load reported no latency outside the first large produce, so there is nothing to compare the first use with")
        if (!complete) die("the background load did not report all " load_records " records sent, so a send failed or it ended early, and its latencies cannot be trusted")
        for (i = 1; i <= n; i++) {
            for (j = i + 1; j <= n; j++) {
                if (outside[j] < outside[i]) { t = outside[i]; outside[i] = outside[j]; outside[j] = t }
            }
        }
        printf "%.0f %.0f %.0f %.0f %.0f\n", cold, warm, cold - warm, outside[int((n + 1) / 2)], during
    }' "$load_file"
POD_SCRIPT
}

replicas=$(proxy_deployment_field '{.spec.replicas}') ||
    fail "could not read the replica count of deployment/$proxy_deployment"
[ "$replicas" = 1 ] ||
    fail "deployment/$proxy_deployment has ${replicas:-no} replicas; the load, the cold produce and the warm produce must reach one pod, so scale it to 1 for the measurement"
cpu_limit=$(proxy_deployment_field '{.spec.template.spec.containers[0].resources.limits.cpu}')
echo "proxy $context/$namespace/$proxy_deployment, cpu limit ${cpu_limit:-none}, small value $small_bytes bytes, large value $large_bytes bytes, $runs runs"
echo "each run restarts the proxy, so do not point this at a proxy that serves traffic"
printf '%s\n' "run cold_large_ms warm_large_ms first_use_ms load_median_max_ms load_max_during_first_use_ms"

run=1
while [ "$run" -le "$runs" ]; do
    in_cluster rollout restart "deployment/$proxy_deployment" >/dev/null
    in_cluster rollout status "deployment/$proxy_deployment" --timeout=300s >/dev/null
    measurement=$(measure_in_tools_pod "orders.measure.$(date +%s).$run")
    printf '%s %s\n' "$run" "$measurement"
    run=$((run + 1))
done

proxy_pods=$(in_cluster get pods --selector "$proxy_selector" --sort-by=.metadata.creationTimestamp --output name) ||
    fail "could not list the proxy pods"
newest_proxy_pod=$(printf '%s\n' "$proxy_pods" | tail -1)
[ -n "$newest_proxy_pod" ] || fail "no proxy pod matches $proxy_selector"
proxy_log=$(in_cluster logs "$newest_proxy_pod" --timestamps) || fail "could not read the log of $newest_proxy_pod"
first_use_lines=$(printf '%s\n' "$proxy_log" | grep -E 'Created AWS clients|Created assume-role credentials provider' | cut -c1-160 || true)
if [ -n "$first_use_lines" ]; then
    echo "proxy log lines for the first use of the last run:"
    echo "$first_use_lines"
else
    echo "the proxy logged no first-use lines: it writes them at INFO, so set KROXYLICIOUS_ROOT_LOG_LEVEL=INFO on the deployment to see them"
fi
