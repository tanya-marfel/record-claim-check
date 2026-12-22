#!/bin/sh
set -eu

repository_root=$(cd "$(dirname "$0")/../.." && pwd)
cluster=${CLUSTER_NAME:-claim-check}
namespace=claim-check
bucket=example-claim-checks-orders
topic="orders.smoke.$(date +%s)"

KUBECONFIG=${KUBECONFIG_FILE:-$repository_root/build/kind/kubeconfig}
export KUBECONFIG

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

in_cluster() {
    kubectl --kubeconfig "$KUBECONFIG" --context "kind-$cluster" --namespace "$namespace" "$@"
}

produce_and_read_back() {
    in_cluster exec -i deploy/kafka -- env TOPIC="$topic" sh -s <<'POD_SCRIPT'
set -eu
bin=/opt/kafka/bin
proxy=claim-check-proxy:9192
broker=kafka:9092

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

repeated_value() {
    head -c "$1" /dev/zero | tr '\0' "$2"
    echo
}

count() {
    tr -d ' '
}

$bin/kafka-topics.sh --bootstrap-server "$broker" --create --topic "$TOPIC" --partitions 1 --replication-factor 1 >/dev/null

{ repeated_value 1024 b; repeated_value 1025 c; repeated_value 5000 a; } |
    $bin/kafka-console-producer.sh --bootstrap-server "$proxy" --topic "$TOPIC"

$bin/kafka-console-consumer.sh --bootstrap-server "$proxy" --topic "$TOPIC" --from-beginning \
    --max-messages 3 --timeout-ms 40000 >/tmp/through-proxy.txt 2>/dev/null || true
$bin/kafka-console-consumer.sh --bootstrap-server "$broker" --topic "$TOPIC" --from-beginning \
    --max-messages 3 --timeout-ms 40000 >/tmp/from-broker.txt 2>/dev/null || true

[ "$(wc -l </tmp/through-proxy.txt | count)" -eq 3 ] || fail "the consumer behind the proxy did not receive 3 records"
[ "$(awk '{printf "%d ", length($0)}' /tmp/through-proxy.txt)" = "1024 1025 5000 " ] ||
    fail "a value restored by the proxy has the wrong length"
[ -z "$(sed -n 1p /tmp/through-proxy.txt | tr -d b)" ] || fail "record 1 was altered"
[ -z "$(sed -n 2p /tmp/through-proxy.txt | tr -d c)" ] || fail "record 2 was not restored"
[ -z "$(sed -n 3p /tmp/through-proxy.txt | tr -d a)" ] || fail "record 3 was not restored"
[ "$(grep -a -c KRC1 /tmp/through-proxy.txt || true)" -eq 0 ] || fail "an envelope reached the consumer"

[ "$(grep -a -o KRC1 /tmp/from-broker.txt | wc -l | count)" -eq 2 ] ||
    fail "the broker does not hold exactly two envelopes"
[ "$(sed -n 1p /tmp/from-broker.txt | awk '{print length($0)}')" -eq 1024 ] ||
    fail "the value at the threshold was not left in the record"
[ -z "$(sed -n 1p /tmp/from-broker.txt | tr -d b)" ] || fail "the value at the threshold was altered"

echo "ok: three values restored through the proxy, two envelopes and one inline value on the broker"
POD_SCRIPT
}

expected_objects() {
    listing=$(in_cluster exec deploy/localstack -- env TOPIC="$topic" sh -c '
        for spec in "1025 c" "5000 a"; do
            set -- $spec
            digest=$(head -c "$1" /dev/zero | tr "\0" "$2" | sha256sum | cut -d" " -f1)
            echo "$1 claim-checks/$TOPIC/$digest"
        done') || fail "could not compute the expected object keys in the LocalStack pod"
    printf '%s\n' "$listing" | sort
}

stored_objects() {
    listing=$(in_cluster exec deploy/localstack -- \
        awslocal s3 ls "s3://$bucket/claim-checks/$topic/" --recursive) ||
        fail "listing the bucket failed or found no object under claim-checks/$topic/"
    printf '%s\n' "$listing" | awk '{ print $3, $4 }' | sort
}

produce_and_read_back

expected=$(expected_objects)
stored=$(stored_objects)
if [ "$expected" != "$stored" ]; then
    echo "FAIL: the bucket does not hold exactly the two offloaded values under their SHA-256 keys" >&2
    echo "expected:" >&2
    echo "$expected" >&2
    echo "stored:" >&2
    echo "$stored" >&2
    exit 1
fi
echo "ok: the bucket holds exactly the two offloaded values under claim-checks/$topic/<sha256>"
echo "PASS"
