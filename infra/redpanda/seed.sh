#!/bin/bash
set -euo pipefail

BROKERS="${REDPANDA_BROKERS:-redpanda:9092}"
TRANSACTIONS_TOPIC="${TRANSACTIONS_TOPIC:-transacoes-financeiras-processadas}"
TRANSACTIONS_DLT_TOPIC="${TRANSACTIONS_DLT_TOPIC:-transacoes-financeiras-processadas.DLT}"
TRANSACTIONS_PARTITIONS="${TRANSACTIONS_PARTITIONS:-3}"

echo "Waiting for Redpanda broker at ${BROKERS}..."
until rpk cluster info --brokers "${BROKERS}" >/dev/null 2>&1; do
  echo "  not ready yet, retrying in 2s..."
  sleep 2
done
echo "Redpanda broker is ready."

create_topic() {
  local name="$1" partitions="$2"
  if rpk topic describe "${name}" --brokers "${BROKERS}" >/dev/null 2>&1; then
    echo "Topic '${name}' already exists, skipping creation."
  else
    echo "Creating topic '${name}' (${partitions} partition(s))..."
    rpk topic create "${name}" --brokers "${BROKERS}" --partitions "${partitions}" --replicas 1
  fi
}

create_topic "${TRANSACTIONS_TOPIC}" "${TRANSACTIONS_PARTITIONS}"
create_topic "${TRANSACTIONS_DLT_TOPIC}" 1

echo "Seed complete. Topics ready: ${TRANSACTIONS_TOPIC} (${TRANSACTIONS_PARTITIONS}p), ${TRANSACTIONS_DLT_TOPIC} (1p)."
