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

in_cluster() {
    kubectl --kubeconfig "$KUBECONFIG" --context "$context" --namespace "$namespace" "$@"
}

in_tools_pod() {
    in_cluster exec -i "deploy/$tools_deployment" -- "$@"
}

measure_in_tools_pod() {
    in_tools_pod env PROXY="$proxy_bootstrap" BROKER="$broker_bootstrap" SMALL="$small_bytes" LARGE="$large_bytes" TOPIC="$1" sh -s <<'POD_SCRIPT'
set -eu
bin=/opt/kafka/bin
load_file=/tmp/first-use-load.txt

now_ms() {
    date +%s%N | cut -b1-13
}

produce() {
    "$bin/kafka-producer-perf-test.sh" --bootstrap-server "$PROXY" --topic "$1" --num-records "$2" \
        --record-size "$3" --throughput "$4" --reporting-interval 100 --command-property acks=all 2>&1
}

latency_ms() {
    tail -1 | awk -F, '{ gsub(/[^0-9.]/, "", $3); print $3 }'
}

"$bin/kafka-topics.sh" --bootstrap-server "$BROKER" --create --topic "$TOPIC" --partitions 1 --replication-factor 1 >/dev/null
"$bin/kafka-topics.sh" --bootstrap-server "$BROKER" --create --topic "$TOPIC.load" --partitions 1 --replication-factor 1 >/dev/null

produce "$TOPIC.load" 1500 "$SMALL" 50 | while IFS= read -r line; do printf '%s %s\n' "$(now_ms)" "$line"; done >"$load_file" &
load_pid=$!
sleep 10

cold_start=$(now_ms)
cold=$(produce "$TOPIC" 1 "$LARGE" -1 | latency_ms)
cold_end=$(now_ms)
warm=$(produce "$TOPIC" 1 "$LARGE" -1 | latency_ms)
wait "$load_pid"

awk -v start="$cold_start" -v end="$cold_end" -v cold="$cold" -v warm="$warm" '
    / ms max latency/ {
        match($0, /[0-9.]+ ms max latency/)
        max = substr($0, RSTART, RLENGTH) + 0
        if ($1 >= start - 500 && $1 <= end + 500) {
            if (max > during) during = max
        }
        else {
            outside[++n] = max
        }
    }
    END {
        for (i = 1; i <= n; i++) {
            for (j = i + 1; j <= n; j++) {
                if (outside[j] < outside[i]) { t = outside[i]; outside[i] = outside[j]; outside[j] = t }
            }
        }
        printf "%.0f %.0f %.0f %.0f %.0f\n", cold, warm, cold - warm, outside[int((n + 1) / 2)], during
    }' "$load_file"

"$bin/kafka-topics.sh" --bootstrap-server "$BROKER" --delete --topic "$TOPIC" >/dev/null 2>&1 || true
"$bin/kafka-topics.sh" --bootstrap-server "$BROKER" --delete --topic "$TOPIC.load" >/dev/null 2>&1 || true
POD_SCRIPT
}

cpu_limit=$(in_cluster get "deployment/$proxy_deployment" -o jsonpath='{.spec.template.spec.containers[0].resources.limits.cpu}')
echo "proxy $context/$namespace/$proxy_deployment, cpu limit ${cpu_limit:-none}, small value $small_bytes bytes, large value $large_bytes bytes, $runs runs"
echo "each run restarts the proxy, so do not point this at a proxy that serves traffic"
printf '%s\n' "run cold_large_ms warm_large_ms first_use_ms load_median_max_ms load_max_during_first_use_ms"

run=1
while [ "$run" -le "$runs" ]; do
    in_cluster rollout restart "deployment/$proxy_deployment" >/dev/null
    in_cluster rollout status "deployment/$proxy_deployment" --timeout=300s >/dev/null
    printf '%s %s\n' "$run" "$(measure_in_tools_pod "orders.measure.$(date +%s).$run")"
    run=$((run + 1))
done

newest_proxy_pod=$(in_cluster get pods --selector "$proxy_selector" --sort-by=.metadata.creationTimestamp --output name | tail -1)
first_use_lines=$(in_cluster logs "$newest_proxy_pod" --timestamps | grep -E 'Created AWS clients|Created assume-role credentials provider' | cut -c1-160 || true)
if [ -n "$first_use_lines" ]; then
    echo "proxy log lines for the first use of the last run:"
    echo "$first_use_lines"
else
    echo "the proxy logged no first-use lines: it writes them at INFO, so set KROXYLICIOUS_ROOT_LOG_LEVEL=INFO on the deployment to see them"
fi
