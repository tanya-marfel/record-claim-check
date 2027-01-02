#!/bin/sh
# Runs Kafka's performance tools against the proxy, inside the client container of loadtest.sh.
set -eu

kafka_bin=${KAFKA_BIN:-/opt/kafka/bin}
raw=${RAW_DIR:-/results/raw}
proxy=proxy:9192
management=http://proxy:9190
sample_produce_seconds=180

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

records_of() {
    echo "${1%x*}"
}

bytes_of() {
    echo "${1#*x}"
}

produce() (
    topic=$1
    records=$2
    value_bytes=$3
    batch_bytes=$(($4 * ($3 + 100)))
    linger=$5
    rate=$6
    output=$7
    limit_seconds=$8
    shift 8
    KAFKA_HEAP_OPTS="-Xmx$PRODUCER_HEAP" timeout -k 10 "$limit_seconds" "$kafka_bin/kafka-producer-perf-test.sh" \
        --bootstrap-server "$proxy" --topic "$topic" --num-records "$records" --record-size "$value_bytes" \
        --throughput "$rate" --print-metrics --command-property acks=all "linger.ms=$linger" "batch.size=$batch_bytes" \
        "max.request.size=$((batch_bytes + 1048576))" "buffer.memory=$((batch_bytes * 4 + 134217728))" \
        metrics.sample.window.ms=86400000 "$@" \
        >"$output" 2>&1 || true
)

consume() (
    topic=$1
    group=$2
    records=$3
    limit_seconds=$4
    output=$5
    KAFKA_HEAP_OPTS="-Xmx$CONSUMER_HEAP" timeout -k 10 "$limit_seconds" "$kafka_bin/kafka-consumer-perf-test.sh" \
        --bootstrap-server "$proxy" --topic "$topic" --group "$group" --num-records "$records" \
        --timeout "$CONSUMER_TIMEOUT_MILLIS" >"$output" 2>&1 || true
)

create_topic() {
    "$kafka_bin/kafka-topics.sh" --bootstrap-server kafka:9092 --create --if-not-exists \
        --topic "$1" --partitions "$2" >/dev/null
}

summary_line() {
    grep '99.9th' "$1" | tail -n 1 || true
}

acknowledged() {
    summary_line "$1" | awk '{ sent = $1 } END { print sent + 0 }'
}

producer_metric() {
    awk -F' : ' -v name="producer-metrics:$1:" 'index($1, name) == 1 { print $2 + 0 }' "$2"
}

consumer_column() {
    awk -F', ' -v column="$1" '/^[0-9][0-9][0-9][0-9]-/ { value = $column } END { print value + 0 }' "$2"
}

consumed() {
    consumer_column 5 "$1"
}

read_in_full() {
    awk -F', ' -v records="$2" -v bytes="$3" '/^[0-9][0-9][0-9][0-9]-/ { megabytes = $3; count = $5 }
        END { exit !(count + 0 >= records && megabytes + 0 >= sprintf("%.4f", records * bytes / 1048576) + 0) }' "$1"
}

fetch_millis() {
    consumer_column 8 "$1"
}

median_and_worst() {
    sort -n "$1" | awk '{ value[NR] = $1 }
        END {
            if (!NR) { print "none"; exit }
            median = (value[int((NR + 1) / 2)] + value[int(NR / 2) + 1]) / 2
            print "median " median ", worst " value[NR]
        }'
}

fewest() {
    sort -n "$1" | awk 'NR == 1 { print; found = 1 } END { if (!found) print "none" }'
}

successful_puts() {
    metrics | awk '/^claim_check_store_call_duration_seconds_count[{]/ && /operation="put"/ && /outcome="success"/ {
        puts += $NF } END { print puts + 0 }'
}

prime() {
    produce "$1" 1 $((THRESHOLD_BYTES + 1)) 1 0 -1 "$raw/$1.prime.produce" "$sample_produce_seconds"
    [ "$(acknowledged "$raw/$1.prime.produce")" -eq 1 ] || return 1
    consume "$1" "$1" 1 120 "$raw/$1.prime.consume"
    read_in_full "$raw/$1.prime.consume" 1 $((THRESHOLD_BYTES + 1))
}

warm_up() {
    topic=loadtest.warm-up-$RUN_ID
    produce "$topic" 1 $((THRESHOLD_BYTES + 1)) 1 0 -1 "$raw/warm-up.produce" "$sample_produce_seconds"
    [ "$(acknowledged "$raw/warm-up.produce")" -eq 1 ] ||
        fail "the proxy did not acknowledge a value: see the proxy log"
    [ "$(successful_puts)" -gt 0 ] || fail "the proxy did not offload a value: see the proxy log"
    consume "$topic" "$topic" 1 120 "$raw/warm-up.consume"
    read_in_full "$raw/warm-up.consume" 1 $((THRESHOLD_BYTES + 1)) ||
        fail "the value did not come back: see the proxy log"
}

batch() {
    shape=$1
    records=$(records_of "$shape")
    bytes=$(bytes_of "$shape")
    produced=0
    fetched=0
    : >"$raw/batch-$shape.produce-ms"
    : >"$raw/batch-$shape.fetch-ms"
    : >"$raw/batch-$shape.per-request"
    topics_used=0
    primed=false
    unprimed=0
    for sample in $(seq 1 "$BATCH_SAMPLES"); do
        if [ "$primed" = false ]; then
            topics_used=$((topics_used + 1))
            topic=loadtest.batch-$RUN_ID-$shape-$topics_used
            if ! prime "$topic"; then
                unprimed=$((unprimed + 1))
                continue
            fi
            primed=true
        fi
        out=$raw/batch-$shape-$sample
        produce "$topic" "$records" "$bytes" "$records" 60000 -1 "$out.produce" "$sample_produce_seconds" \
            retries=0 enable.idempotence=false
        if [ "$(acknowledged "$out.produce")" -ne "$records" ]; then
            primed=false
            continue
        fi
        produced=$((produced + 1))
        producer_metric request-latency-max "$out.produce" >>"$raw/batch-$shape.produce-ms"
        producer_metric records-per-request-avg "$out.produce" >>"$raw/batch-$shape.per-request"
        consume "$topic" "$topic" "$records" 120 "$out.consume"
        if ! read_in_full "$out.consume" "$records" "$bytes"; then
            primed=false
            continue
        fi
        fetched=$((fetched + 1))
        fetch_millis "$out.consume" >>"$raw/batch-$shape.fetch-ms"
    done
    echo "- $shape: $produced of $((BATCH_SAMPLES - unprimed)) batches acknowledged, $fetched fetched back"
    [ "$unprimed" -eq 0 ] || echo "  - samples not timed because priming failed: $unprimed"
    echo "  - produce request ms: $(median_and_worst "$raw/batch-$shape.produce-ms")"
    echo "  - fetch ms: $(median_and_worst "$raw/batch-$shape.fetch-ms")"
    echo "  - records in a produce request, fewest: $(fewest "$raw/batch-$shape.per-request")"
    [ "$unprimed" -lt "$BATCH_SAMPLES" ] || fail "no sample of $shape could be primed: see the proxy log"
}

lag_records() {
    echo $((LAG_BACKLOG_MIB * 1048576 / $(bytes_of "$LAG_SHAPE")))
}

backlog() {
    topic=loadtest.lag-$RUN_ID
    total=$(lag_records)
    [ "$total" -gt 0 ] || fail "LAG_BACKLOG_MIB holds no value of LAG_SHAPE"
    create_topic "$topic" "$LAG_PARTITIONS"
    produce "$topic" "$total" "$(bytes_of "$LAG_SHAPE")" "$(records_of "$LAG_SHAPE")" 500 -1 "$raw/backlog.produce" \
        "$LAG_TIMEOUT_SECONDS"
    sent=$(acknowledged "$raw/backlog.produce")
    echo "- backlog: $sent of $total records acknowledged," \
        "$(producer_metric records-per-request-avg "$raw/backlog.produce") in a produce request on average"
    [ "$sent" -eq "$total" ] || fail "the backlog is incomplete: see the proxy log"
    offloaded=$(successful_puts)
    [ "$offloaded" -ge "$total" ] || fail "only $offloaded of $total values were offloaded: see the proxy log"
}

lag() {
    consumers=$1
    total=$(lag_records)
    for consumer in $(seq 1 "$consumers"); do
        consume "loadtest.lag-$RUN_ID" "lag-$RUN_ID-$consumers-$consumer" "$total" "$LAG_TIMEOUT_SECONDS" \
            "$raw/lag-$consumers-$consumer.consume" &
    done
    wait
    caught_up=0
    : >"$raw/lag-$consumers.fetch-ms"
    for consumer in $(seq 1 "$consumers"); do
        out=$raw/lag-$consumers-$consumer.consume
        read_in_full "$out" "$total" "$(bytes_of "$LAG_SHAPE")" || continue
        caught_up=$((caught_up + 1))
        fetch_millis "$out" >>"$raw/lag-$consumers.fetch-ms"
    done
    echo "- $caught_up of $consumers consumers read all $total records within $LAG_TIMEOUT_SECONDS s"
    echo "  - fetch ms: $(median_and_worst "$raw/lag-$consumers.fetch-ms")"
}

steady() {
    topic=loadtest.steady-$RUN_ID
    records=$(records_of "$STEADY_SHAPE")
    per_second=$((STEADY_BATCHES_PER_SECOND * records))
    per_producer=$((per_second * STEADY_SECONDS / STEADY_PRODUCERS))
    [ "$per_producer" -gt 0 ] || fail "each of the $STEADY_PRODUCERS steady producers would send nothing"
    total=$((per_producer * STEADY_PRODUCERS))
    rate=$(awk "BEGIN { printf \"%.3f\", $per_second / $STEADY_PRODUCERS }")
    create_topic "$topic" "$STEADY_PARTITIONS"
    for group in $(seq 1 "$STEADY_CONSUMERS"); do
        consume "$topic" "steady-$RUN_ID-$group" "$total" $((STEADY_SECONDS + 180)) "$raw/steady-$group.consume" &
    done
    for producer in $(seq 1 "$STEADY_PRODUCERS"); do
        produce "$topic" "$per_producer" "$(bytes_of "$STEADY_SHAPE")" "$records" 500 "$rate" \
            "$raw/steady-$producer.produce" $((STEADY_SECONDS + 180)) &
    done
    wait
    echo "- asked for $per_second records/s for $STEADY_SECONDS s"
    unreported=0
    for producer in $(seq 1 "$STEADY_PRODUCERS"); do
        out=$raw/steady-$producer.produce
        report=$(summary_line "$out")
        [ -n "$report" ] || unreported=$((unreported + 1))
        echo "- producer $producer, of $per_producer records: ${report:-no final report, see $out}"
        echo "  - produce request ms: average $(producer_metric request-latency-avg "$out")," \
            "worst $(producer_metric request-latency-max "$out")"
    done
    for group in $(seq 1 "$STEADY_CONSUMERS"); do
        out=$raw/steady-$group.consume
        shortfall=
        [ "$(consumed "$out")" -lt "$total" ] || read_in_full "$out" "$total" "$(bytes_of "$STEADY_SHAPE")" ||
            shortfall=", without their full values"
        echo "- consumer group $group: read $(consumed "$out") of $total records$shortfall"
    done
    [ "$unreported" -eq 0 ] || fail "a steady producer gave no final report: see the proxy log"
}

wait_live() {
    for _ in $(seq 1 60); do
        timeout -k 1 2 wget -qO /dev/null "$management/livez" 2>/dev/null && return 0
        sleep 1
    done
    fail "the proxy did not come up"
}

metrics() {
    timeout -k 5 10 wget -qO- "$management/metrics"
}

mkdir -p "$raw"
command=$1
shift
case "$command" in
    wait-live) wait_live ;;
    warm-up) warm_up ;;
    batch) batch "$1" ;;
    backlog) backlog ;;
    lag) lag "$1" ;;
    steady) steady ;;
    metrics) metrics ;;
    *) fail "unknown command $command" ;;
esac
