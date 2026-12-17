#!/usr/bin/env bash
# Creates the topics from spec §5.2. Idempotent.
set -euo pipefail
KT=/opt/kafka/bin/kafka-topics.sh
DAY=86400000

create() {  # name partitions retention_ms
  $KT --bootstrap-server "$BOOTSTRAP" --create --if-not-exists --topic "$1" \
      --partitions "$2" --replication-factor 3 \
      --config min.insync.replicas=2 --config retention.ms="$3"
}

create transactions 12 $((7 * DAY))
create features     12 $((1 * DAY))
create decisions    12 $((30 * DAY))
create labels        6 $((90 * DAY))
create dlq           3 $((14 * DAY))

$KT --bootstrap-server "$BOOTSTRAP" --describe | grep -E '^Topic:' || true
