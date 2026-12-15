#!/usr/bin/env bash
set -euo pipefail
topic="${1:-uas-accidents-v1}"
file="${2:-/tmp/uas-events.jsonl}"
expected=100000
lines=$(wc -l < "$file")
if [[ "$lines" -ne "$expected" ]]; then echo "Expected $expected JSON lines; found $lines" >&2; exit 1; fi
# Keep one Kafka producer process; pace the historic records in groups of 1000.
{
  n=0
  while IFS= read -r line; do
    printf '%s\n' "$line"
    ((n+=1))
    if (( n % 1000 == 0 )); then sleep 1; fi
  done < "$file"
} | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic "$topic" --producer-property acks=all --producer-property enable.idempotence=true
printf 'Submitted %s lines; verify broker offsets and Cassandra totals.\n' "$lines"
