#!/bin/bash
set -euo pipefail

ENDPOINT_URL="${DYNAMODB_ENDPOINT_URL:-http://dynamodb:8000}"
BALANCES_TABLE_NAME="${ACCOUNT_BALANCES_TABLE:-AccountBalances}"
REGION="${AWS_DEFAULT_REGION:-us-east-1}"
SEED_FILE="/dynamodb-seed/account-balances-seed.json"

echo "Waiting for DynamoDB Local at ${ENDPOINT_URL}..."
until aws dynamodb list-tables --endpoint-url "${ENDPOINT_URL}" --region "${REGION}" >/dev/null 2>&1; do
  echo "  not ready yet, retrying in 2s..."
  sleep 2
done
echo "DynamoDB Local is ready."

if aws dynamodb describe-table --table-name "${BALANCES_TABLE_NAME}" --endpoint-url "${ENDPOINT_URL}" --region "${REGION}" >/dev/null 2>&1; then
  echo "Table '${BALANCES_TABLE_NAME}' already exists, skipping creation."
else
  echo "Creating table '${BALANCES_TABLE_NAME}'..."
  aws dynamodb create-table \
    --table-name "${BALANCES_TABLE_NAME}" \
    --attribute-definitions \
        AttributeName=accountId,AttributeType=S \
        AttributeName=ownerId,AttributeType=S \
    --key-schema AttributeName=accountId,KeyType=HASH \
    --global-secondary-indexes \
        'IndexName=owner-index,KeySchema=[{AttributeName=ownerId,KeyType=HASH}],Projection={ProjectionType=KEYS_ONLY}' \
    --billing-mode PAY_PER_REQUEST \
    --endpoint-url "${ENDPOINT_URL}" \
    --region "${REGION}" >/dev/null
  aws dynamodb wait table-exists \
    --table-name "${BALANCES_TABLE_NAME}" \
    --endpoint-url "${ENDPOINT_URL}" \
    --region "${REGION}"
  echo "Table '${BALANCES_TABLE_NAME}' created."
fi

echo "Seeding demo balances from ${SEED_FILE}..."
aws dynamodb batch-write-item \
  --request-items "file://${SEED_FILE}" \
  --endpoint-url "${ENDPOINT_URL}" \
  --region "${REGION}" >/dev/null

COUNT=$(aws dynamodb scan \
  --table-name "${BALANCES_TABLE_NAME}" \
  --endpoint-url "${ENDPOINT_URL}" \
  --region "${REGION}" \
  --select COUNT \
  --query 'Count' \
  --output text)

echo "Seed complete. '${BALANCES_TABLE_NAME}' now has ${COUNT} item(s)."
