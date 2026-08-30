# Load helper

Publishes a large batch of transaction events to `transacoes-financeiras-processadas` for
**many accounts**, with timestamps in **random order** (older arriving after newer) and a
sprinkle of exact duplicates — exercising the ingestion path's out-of-order / idempotency
handling at volume.

```bash
make kafka-produce-load                 # M=1000 accounts, N=100000 events
M=50000 N=1000000 make kafka-produce-load
```

- `M` distinct accounts (default 1000), `N` events (default 100000), plus ~`N/25` exact duplicates.
- Every account gets at least one event.
- Streams straight into `rpk` — no intermediate files, no waiting, no assertions.

Inspect afterwards via `/actuator/prometheus` (`transactions_consumed_total{outcome}`),
the DynamoDB Admin console, or `GET /balances/{accountId}`.

Correctness of last-write-wins under out-of-order + concurrent delivery is covered by the
automated tests (`DynamoDbAccountBalanceIntegrationTest`, `UpdateBalanceFromTransactionServiceTest`).
