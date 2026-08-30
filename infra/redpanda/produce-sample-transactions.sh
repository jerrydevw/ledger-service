#!/bin/bash
set -euo pipefail

TOPIC="${1:-transacoes-financeiras-processadas}"
BROKERS="${REDPANDA_BROKERS:-redpanda:9092}"

ACCOUNT_ID="5b19c8b6-0cc4-4c72-a989-0c2ee15fa975"
OWNER_ID="315e3cfe-f4af-4cd2-b298-a449e614349a"

emit() {
  printf '%s\t{"transaction":{"id":"%s","type":"%s","amount":%s,"currency":"BRL","status":"%s","timestamp":%s},"account":{"id":"%s","owner":"%s","created_at":1634874339000000,"status":"ENABLED","balance":{"amount":%s,"currency":"BRL"}}}\n' \
    "$ACCOUNT_ID" "$1" "$2" "$3" "$4" "$5" "$ACCOUNT_ID" "$OWNER_ID" "$6"
}

{
  emit "8e8ae808-b154-48b5-9f3e-553935cc4543" CREDIT  97.07 APPROVED 1751641364589998 183.12
  emit "a1111111-1111-4111-8111-111111111111" DEBIT   20.00 DECLINED 1751641400000000 77.10
  emit "a1111111-1111-4111-8111-111111111111" DEBIT   20.00 DECLINED 1751641400000000 77.10
  emit "b2222222-2222-4222-8222-222222222222" CREDIT  10.00 APPROVED 1700000000000000 999.99
} | rpk topic produce "${TOPIC}" --brokers "${BROKERS}" -f '%k\t%v\n'

echo "Published 4 sample event(s) for account ${ACCOUNT_ID} to '${TOPIC}'."
echo "Expected final balance: 77.10 BRL (event #2 wins; #3 duplicate and #4 stale are ignored)."
