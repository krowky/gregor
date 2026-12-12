#!/usr/bin/env bash
# Resets the 'orders' and 'empty-topic' test topics in the docker-compose Kafka and seeds 300 messages
# plus a 'billing-service' consumer group that has consumed 120 of them. Used by tests/Gregor.E2E.
set -euo pipefail
cd "$(dirname "$0")/.."
K="docker compose exec -T kafka /opt/kafka/bin"; B="--bootstrap-server localhost:9092"

$K/kafka-topics.sh $B --delete --topic orders 2>/dev/null || true
$K/kafka-topics.sh $B --delete --topic 'payments-avro-.*|shipments-proto-.*' 2>/dev/null || true
$K/kafka-consumer-groups.sh $B --delete --group active-group >/dev/null 2>&1 || true
$K/kafka-consumer-groups.sh $B --delete --group billing-service >/dev/null 2>&1 || true
sleep 3
$K/kafka-topics.sh $B --create --topic orders --partitions 3
$K/kafka-topics.sh $B --create --if-not-exists --topic empty-topic --partitions 2

python3 -c "
import json
for i in range(1, 301):
    src = 'billing' if i % 2 else 'shop'
    status = 'FAILED' if i % 10 == 0 else 'OK'
    print(f'source:{src}\torder-{i}\t' + json.dumps({'id': i, 'status': status, 'amount': i * 3}))
" | $K/kafka-console-producer.sh $B --topic orders \
    --property parse.key=true --property parse.headers=true \
    --property key.separator=$'\t' --property headers.delimiter=$'\t'

$K/kafka-console-consumer.sh $B --topic orders --group billing-service --from-beginning --max-messages 120 >/dev/null
echo "Seeded: orders (300 msgs, 3 partitions), empty-topic, group billing-service (120 consumed)"
