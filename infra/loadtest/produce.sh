#!/usr/bin/env bash
set -euo pipefail

M="${M:-1000}"
N="${N:-100000}"
TOPIC="${TOPIC:-transacoes-financeiras-processadas}"
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"

echo "generating $N events for $M accounts, shuffled (older timestamps arrive after newer)..."

awk -v m="$M" -v n="$N" -v base="$(date +%s)000000" -v seed="$RANDOM$$" \
    -f "$HERE/generate.awk" /dev/null \
  | LC_ALL=C sort -s -k1,1 \
  | cut -f2- \
  | ( cd "$ROOT" && docker compose run --rm -T --entrypoint rpk redpanda-seed \
        topic produce "$TOPIC" --brokers redpanda:9092 -f '%k\t%v\n' >/dev/null )

echo "published ~$((N + M)) events (+ ~$((N / 25)) exact duplicates) across $M accounts to '$TOPIC'."
