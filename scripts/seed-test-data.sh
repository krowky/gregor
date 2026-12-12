#!/usr/bin/env bash
# Resets the 'orders' and 'empty-topic' test topics in the compose.yaml Kafka (podman compose up -d) and seeds 300
# messages plus a 'billing-service' consumer group that has consumed 120 of them. Used by tests/Gregor.E2E.
set -euo pipefail
cd "$(dirname "$0")/.."
# Git Bash on Windows would turn the container paths below (/opt/kafka/...) into Windows paths.
export MSYS_NO_PATHCONV=1
# The container by its container_name in compose.yaml: compose providers name containers differently otherwise.
K="podman exec -i gregor-kafka /opt/kafka/bin"; B="--bootstrap-server localhost:9092"

$K/kafka-topics.sh $B --delete --topic orders 2>/dev/null || true
$K/kafka-topics.sh $B --delete --topic 'payments-avro-.*|shipments-proto-.*' 2>/dev/null || true
$K/kafka-consumer-groups.sh $B --delete --group active-group >/dev/null 2>&1 || true
$K/kafka-consumer-groups.sh $B --delete --group billing-service >/dev/null 2>&1 || true
sleep 3
$K/kafka-topics.sh $B --create --topic orders --partitions 3
$K/kafka-topics.sh $B --create --if-not-exists --topic empty-topic --partitions 2

for ((i = 1; i <= 300; i++)); do
    src=shop; ((i % 2)) && src=billing
    status=OK; ((i % 10 == 0)) && status=FAILED
    printf 'source:%s\torder-%d\t{"id": %d, "status": "%s", "amount": %d}\n' "$src" "$i" "$i" "$status" $((i * 3))
done | $K/kafka-console-producer.sh $B --topic orders \
    --property parse.key=true --property parse.headers=true \
    --property key.separator=$'\t' --property headers.delimiter=$'\t'

$K/kafka-console-consumer.sh $B --topic orders --group billing-service --from-beginning --max-messages 120 >/dev/null
echo "Seeded: orders (300 msgs, 3 partitions), empty-topic, group billing-service (120 consumed)"
