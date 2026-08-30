# Testes manuais — Consulta de Saldo v2

Roteiro de aceitação: cada regra de negócio (RN-*) e requisito do desafio, com a **mensagem
para publicar** e o **comando para validar**. Complementa a suíte automatizada
(`make test` / `make integration-test`), não a substitui.

---

## Pré-requisitos

```bash
make db-up kafka-up          # DynamoDB + Redpanda + seeds (cria a tabela e os tópicos)
# app: rodando no IntelliJ (localhost:8080) ou `make up`
curl -s localhost:8080/actuator/health | jq .status      # "UP"
```

O seed já insere 4 contas de demonstração — a canônica:

| accountId | owner | saldo |
|---|---|---|
| `5b19c8b6-0cc4-4c72-a989-0c2ee15fa975` | `315e3cfe-f4af-4cd2-b298-a449e614349a` | `183.12 BRL` |

### Helpers (rode da raiz do repo)

```bash
# publica uma mensagem no tópico, com key = accountId
pub() { printf '%s\t%s\n' "$1" "$2" \
  | docker compose run --rm -T --entrypoint rpk redpanda-seed \
      topic produce transacoes-financeiras-processadas --brokers redpanda:9092 -f '%k\t%v\n'; }

# consulta o saldo
bal() { curl -s -i "http://localhost:8080/balances/$1"; }

# item cru no DynamoDB
item() { docker compose run --rm -T --entrypoint aws dynamodb-seed dynamodb get-item \
  --table-name AccountBalances --key "{\"accountId\":{\"S\":\"$1\"}}" \
  --endpoint-url http://dynamodb:8000 --region us-east-1; }

# mensagens que foram para a Dead Letter
dlt() { make kafka-consume TOPIC=transacoes-financeiras-processadas.DLT; }
```

> Alternativa para publicar sem CLI: **Redpanda Console** → http://localhost:8081 → tópico
> `transacoes-financeiras-processadas` → *Produce Message* → cole o JSON em *Value* e o
> `accountId` em *Key*.

Espere ~1–2 s após publicar antes de consultar (consumo assíncrono).

---

## Índice

| # | Requisito | O que prova |
|---|---|---|
| [1](#1-rn-api-01--contrato-do-get) | RN-API-01 | shape exato do `GET /balances/{accountId}` |
| [2](#2-rn-api-02--conta-inexistente--404) | RN-API-02 | conta inexistente → 404 `problem+json` |
| [3](#3-rn-api-03--uuid-inválido--400) | RN-API-03 | path não-UUID → 400 `problem+json` |
| [4](#4-rn-ing-02--fora-de-ordem-out-of-order) | RN-ING-02 | evento antigo depois do novo → ignorado |
| [5](#5-rn-ing-03--idempotência-mensagem-duplicada) | RN-ING-03 | mesma mensagem 2× → grava 1×, sem erro |
| [6](#6-rn-ing-04--status-não-é-filtro) | RN-ING-04 | APPROVED / DECLINED / REJECTED todos aplicam |
| [7](#7-rn-ing-01--validação-de-schema--dlt) | RN-ING-01 | campo faltando / JSON quebrado → DLT, não persiste |
| [8](#8-rn-dat-01--modelo-de-dados) | RN-DAT-01 | atributos e tipos no DynamoDB, escala preservada |
| [9](#9-rn-rnf-01--leitura-o1) | RN-RNF-01 | `GET` = GetItem por PK, latência baixa |
| [10](#10-rn-rnf-02--resiliência-dependência-fora) | RN-RNF-02 | DynamoDB fora → retry + backoff → DLT; circuit breaker no read |
| [11](#11-corner-cases-do-enunciado) | enunciado | currency inválida, µs, saldo negativo, timestamp ≤ 0 |
| [12](#12-production-readiness) | enunciado | health, métricas, logs, container |

---

## 1. RN-API-01 — contrato do GET

```bash
bal 5b19c8b6-0cc4-4c72-a989-0c2ee15fa975
```

✅ **Critério:** `200 OK`, `Content-Type: application/json`, corpo **exatamente**:

```json
{
  "id": "5b19c8b6-0cc4-4c72-a989-0c2ee15fa975",
  "owner": "315e3cfe-f4af-4cd2-b298-a449e614349a",
  "balance": { "amount": 183.12, "currency": "BRL" },
  "updated_at": "2025-07-04T12:02:44.589-03:00"
}
```

- `updated_at` em ISO-8601 com offset `-03:00` e **sempre 3 casas de milissegundo**, derivado do `transaction.timestamp`.
- `balance.amount` numérico, escala preservada.

---

## 2. RN-API-02 — conta inexistente → 404

```bash
bal 00000000-0000-4000-8000-000000000000
```

✅ **Critério:** `404 Not Found`, `Content-Type: application/problem+json`, corpo com
`title`, `status: 404`, `detail` mencionando o `accountId`.

---

## 3. RN-API-03 — UUID inválido → 400

```bash
bal nao-e-um-uuid
```

✅ **Critério:** `400 Bad Request`, `application/problem+json`, `status: 400`.

---

## 4. RN-ING-02 — fora de ordem (out-of-order)

Conta nova `11111111-1111-4111-8111-111111111111`. Publique o **mais novo primeiro**:

```bash
# t = 1751641400000000  (2025-07-04T12:03:20-03:00) — saldo 500.00
pub 11111111-1111-4111-8111-111111111111 '{"transaction":{"id":"aaaa1111-1111-4111-8111-111111111111","type":"CREDIT","amount":500.00,"currency":"BRL","status":"APPROVED","timestamp":1751641400000000},"account":{"id":"11111111-1111-4111-8111-111111111111","owner":"99999999-9999-4999-8999-999999999999","created_at":1634874339000000,"status":"ENABLED","balance":{"amount":500.00,"currency":"BRL"}}}'

# t = 1700000000000000  (2023-11-14, MAIS ANTIGO) — saldo 999.99
pub 11111111-1111-4111-8111-111111111111 '{"transaction":{"id":"aaaa2222-2222-4222-8222-222222222222","type":"DEBIT","amount":10.00,"currency":"BRL","status":"APPROVED","timestamp":1700000000000000},"account":{"id":"11111111-1111-4111-8111-111111111111","owner":"99999999-9999-4999-8999-999999999999","created_at":1634874339000000,"status":"ENABLED","balance":{"amount":999.99,"currency":"BRL"}}}'
```

```bash
bal 11111111-1111-4111-8111-111111111111
```

✅ **Critério:** `balance.amount == 500.00` (o evento antigo **não** sobrescreveu),
`updated_at == 2025-07-04T12:03:20.000-03:00`. Nos logs da app: `Ignored stale/duplicate
transaction` (nível DEBUG) — **sem erro, sem DLT**.

---

## 5. RN-ING-03 — idempotência (mensagem duplicada)

Conta `22222222-2222-4222-8222-222222222222`. Publique a **mesma mensagem 3×** (id e
timestamp idênticos):

```bash
MSG='{"transaction":{"id":"bbbb1111-1111-4111-8111-111111111111","type":"CREDIT","amount":250.00,"currency":"BRL","status":"APPROVED","timestamp":1751641364589998},"account":{"id":"22222222-2222-4222-8222-222222222222","owner":"99999999-9999-4999-8999-999999999999","created_at":1634874339000000,"status":"ENABLED","balance":{"amount":250.00,"currency":"BRL"}}}'
pub 22222222-2222-4222-8222-222222222222 "$MSG"
pub 22222222-2222-4222-8222-222222222222 "$MSG"
pub 22222222-2222-4222-8222-222222222222 "$MSG"
```

```bash
bal 22222222-2222-4222-8222-222222222222
curl -s localhost:8080/actuator/prometheus | grep 'transactions_consumed_total.*outcome="ignored"'
```

✅ **Critério:** `balance.amount == 250.00`; `transactions_consumed_total{outcome="ignored"}`
subiu **2** (a 2ª e a 3ª entregas); nenhuma exceção nos logs; nada na DLT.

---

## 6. RN-ING-04 — status não é filtro

Conta `33333333-3333-4333-8333-333333333333`. Timestamps **crescentes**, status variando:

```bash
# APPROVED, t=...001, saldo 100.00
pub 33333333-3333-4333-8333-333333333333 '{"transaction":{"id":"cccc1111-1111-4111-8111-111111111111","type":"CREDIT","amount":100.00,"currency":"BRL","status":"APPROVED","timestamp":1751641364000001},"account":{"id":"33333333-3333-4333-8333-333333333333","owner":"99999999-9999-4999-8999-999999999999","created_at":1634874339000000,"status":"ENABLED","balance":{"amount":100.00,"currency":"BRL"}}}'
# DECLINED, t=...002, saldo 80.00
pub 33333333-3333-4333-8333-333333333333 '{"transaction":{"id":"cccc2222-2222-4222-8222-222222222222","type":"DEBIT","amount":20.00,"currency":"BRL","status":"DECLINED","timestamp":1751641364000002},"account":{"id":"33333333-3333-4333-8333-333333333333","owner":"99999999-9999-4999-8999-999999999999","created_at":1634874339000000,"status":"ENABLED","balance":{"amount":80.00,"currency":"BRL"}}}'
# REJECTED, t=...003, saldo 60.00
pub 33333333-3333-4333-8333-333333333333 '{"transaction":{"id":"cccc3333-3333-4333-8333-333333333333","type":"DEBIT","amount":20.00,"currency":"BRL","status":"REJECTED","timestamp":1751641364000003},"account":{"id":"33333333-3333-4333-8333-333333333333","owner":"99999999-9999-4999-8999-999999999999","created_at":1634874339000000,"status":"ENABLED","balance":{"amount":60.00,"currency":"BRL"}}}'
```

```bash
bal 33333333-3333-4333-8333-333333333333
```

✅ **Critério:** `balance.amount == 60.00` — o evento `REJECTED` (mais recente) venceu; status
**não** bloqueia a atualização.

---

## 7. RN-ING-01 — validação de schema → DLT

Conta `44444444-4444-4444-8444-444444444444`. Publique mensagens inválidas:

```bash
# a) falta transaction.timestamp
pub 44444444-4444-4444-8444-444444444444 '{"transaction":{"id":"dddd1111-1111-4111-8111-111111111111","type":"CREDIT","amount":10.00,"currency":"BRL","status":"APPROVED"},"account":{"id":"44444444-4444-4444-8444-444444444444","owner":"99999999-9999-4999-8999-999999999999","created_at":1634874339000000,"status":"ENABLED","balance":{"amount":10.00,"currency":"BRL"}}}'

# b) falta account.balance.amount
pub 44444444-4444-4444-8444-444444444444 '{"transaction":{"id":"dddd2222-2222-4222-8222-222222222222","type":"CREDIT","amount":10.00,"currency":"BRL","status":"APPROVED","timestamp":1751641364589998},"account":{"id":"44444444-4444-4444-8444-444444444444","owner":"99999999-9999-4999-8999-999999999999","created_at":1634874339000000,"status":"ENABLED","balance":{"currency":"BRL"}}}'

# c) account.id não é UUID
pub 44444444-4444-4444-8444-444444444444 '{"transaction":{"id":"dddd3333-3333-4333-8333-333333333333","type":"CREDIT","amount":10.00,"currency":"BRL","status":"APPROVED","timestamp":1751641364589998},"account":{"id":"conta-123","owner":"99999999-9999-4999-8999-999999999999","created_at":1634874339000000,"status":"ENABLED","balance":{"amount":10.00,"currency":"BRL"}}}'

# d) JSON quebrado
pub 44444444-4444-4444-8444-444444444444 '{ isto nao e json'
```

```bash
dlt                                                     # deve listar as 4 mensagens acima
bal 44444444-4444-4444-8444-444444444444                # 404 — nada foi persistido
curl -s localhost:8080/actuator/prometheus | grep 'transactions_consumed_total.*outcome="rejected"'
```

✅ **Critério:** as 4 mensagens aparecem em `transacoes-financeiras-processadas.DLT`;
`GET` da conta → **404** (nada gravado); o offset avança (partição não trava);
o JSON quebrado incrementa `transactions_consumed_total{outcome="rejected"}`.

---

## 8. RN-DAT-01 — modelo de dados

Após o teste 6:

```bash
item 33333333-3333-4333-8333-333333333333
```

✅ **Critério:** item com os atributos e tipos:

| Atributo | Tipo | Exemplo |
|---|---|---|
| `accountId` | S | `33333333-...` |
| `ownerId` | S | `99999999-...` |
| `balanceAmount` | **S** | `"60.00"` (escala preservada, não `60`) |
| `balanceCurrency` | S | `BRL` |
| `accountStatus` | S | `ENABLED` |
| `lastTransactionId` | S | `cccc3333-...` |
| `lastTransactionTimestamp` | **N** | `1751641364000003` (µs) |
| `updatedAt` | S | ISO-8601 `-03:00`, sempre 3 casas de ms (`.SSS`) |
| `ingestedAt` | S | ISO-8601 `Z` (wall-clock, observabilidade) |

Teste extra de escala — publique `amount: 100.00` numa conta nova e confirme `item` →
`balanceAmount {"S":"100.00"}` e `GET` → `"amount":100.00` (não `100`).

---

## 9. RN-RNF-01 — leitura O(1)

```bash
for i in $(seq 1 10); do
  curl -s -o /dev/null -w '%{time_total}s\n' \
    http://localhost:8080/balances/5b19c8b6-0cc4-4c72-a989-0c2ee15fa975
done
curl -s localhost:8080/actuator/prometheus \
  | grep 'http_server_requests_seconds.*uri="/balances/{accountId}"'
```

✅ **Critério:** cada chamada em poucos ms (é um `GetItem` na partition key, sem `Scan`/
`Query`); `http_server_requests_seconds` mostra `count` subindo e latência baixa.

---

## 10. RN-RNF-02 — resiliência (dependência fora)

> Use `pause`/`unpause` (não `stop`) — congela o processo mantendo os dados.

### 10a. Ingestão: retry + backoff → DLT

```bash
docker compose logs -f --tail=0 &          # observe em outra aba
docker compose pause dynamodb

pub 77777777-7777-4777-8777-777777777777 '{"transaction":{"id":"eeee1111-1111-4111-8111-111111111111","type":"CREDIT","amount":42.00,"currency":"BRL","status":"APPROVED","timestamp":1751641364589998},"account":{"id":"77777777-7777-4777-8777-777777777777","owner":"99999999-9999-4999-8999-999999999999","created_at":1634874339000000,"status":"ENABLED","balance":{"amount":42.00,"currency":"BRL"}}}'
```

Nos logs: tentativas com backoff exponencial (`~0.5s → 1s → 2s → …`) e, ao esgotar,
`Routing record to DLT`. Depois:

```bash
docker compose unpause dynamodb
dlt                                        # a mensagem eeee1111 deve estar lá
```

✅ **Critério:** durante a indisponibilidade a app **retenta com backoff** e só então manda
para a DLT; ao voltar, novas mensagens gravam normalmente; a mensagem que falhou **não** é
reprocessada automaticamente (replay é passo manual, documentado no README).

### 10b. Leitura: circuit breaker → 503

```bash
docker compose pause dynamodb
for i in $(seq 1 15); do
  curl -s -o /dev/null -w '%{http_code} %{time_total}s\n' \
    http://localhost:8080/balances/5b19c8b6-0cc4-4c72-a989-0c2ee15fa975
done
curl -s localhost:8080/actuator/prometheus | grep 'resilience4j_circuitbreaker_state.*dynamodb-read'
curl -s localhost:8080/actuator/health | jq '.status, .components.accountBalancesDynamoDb.status'
docker compose unpause dynamodb
```

✅ **Critério:** primeiras chamadas retornam erro após timeout (~800 ms); após ~10 falhas o
circuit **abre** e passa a devolver **`503` instantâneo** (`application/problem+json`,
`title: "Service unavailable"`); `resilience4j_circuitbreaker_state{name="dynamodb-read"}`
vai a `open`; `/actuator/health` e o indicador `accountBalancesDynamoDb` vão a `DOWN`
(readiness `DOWN`). ~5 s após o `unpause` o circuit fecha e volta a `200`.

---

## 11. Corner cases do enunciado

### 11a. Currency fora do ISO 4217 → DLT

```bash
pub 55555555-5555-4555-8555-555555555555 '{"transaction":{"id":"ffff1111-1111-4111-8111-111111111111","type":"CREDIT","amount":10.00,"currency":"BRL","status":"APPROVED","timestamp":1751641364589998},"account":{"id":"55555555-5555-4555-8555-555555555555","owner":"99999999-9999-4999-8999-999999999999","created_at":1634874339000000,"status":"ENABLED","balance":{"amount":10.00,"currency":"REAL"}}}'
dlt                                        # ffff1111 na DLT (InvalidTransactionEventException)
bal 55555555-5555-4555-8555-555555555555   # 404
```

✅ **Critério:** `balance.currency` não-ISO-4217 → mensagem rejeitada (DLT), não persistida.

### 11b. Timestamp em microssegundos (não ms)

```bash
pub 88888888-8888-4888-8888-888888888888 '{"transaction":{"id":"9999aaaa-1111-4111-8111-111111111111","type":"CREDIT","amount":183.12,"currency":"BRL","status":"APPROVED","timestamp":1751641364589998},"account":{"id":"88888888-8888-4888-8888-888888888888","owner":"99999999-9999-4999-8999-999999999999","created_at":1634874339000000,"status":"ENABLED","balance":{"amount":183.12,"currency":"BRL"}}}'
bal 88888888-8888-4888-8888-888888888888
```

✅ **Critério:** `updated_at == 2025-07-04T12:02:44.589-03:00` (µs interpretado como µs e
renderizado com 3 casas de ms; se fosse tratado como ms cairia num futuro absurdo, ~ano
57000). O `item` mostra `lastTransactionTimestamp` `1751641364589998` intacto (µs, sem perda).

### 11c. Saldo negativo (overdraft) — aceito

```bash
pub 66666666-6666-4666-8666-666666666666 '{"transaction":{"id":"6666aaaa-1111-4111-8111-111111111111","type":"DEBIT","amount":300.00,"currency":"BRL","status":"APPROVED","timestamp":1751641364589998},"account":{"id":"66666666-6666-4666-8666-666666666666","owner":"99999999-9999-4999-8999-999999999999","created_at":1634874339000000,"status":"ENABLED","balance":{"amount":-45.90,"currency":"BRL"}}}'
bal 66666666-6666-4666-8666-666666666666
```

✅ **Critério:** `balance.amount == -45.90` — snapshot negativo é persistido como veio
(o serviço não recalcula nem valida sinal do saldo).

### 11d. Timestamp ≤ 0 → DLT

```bash
pub 66666666-6666-4666-8666-666666666666 '{"transaction":{"id":"6666bbbb-1111-4111-8111-111111111111","type":"CREDIT","amount":10.00,"currency":"BRL","status":"APPROVED","timestamp":0},"account":{"id":"66666666-6666-4666-8666-666666666666","owner":"99999999-9999-4999-8999-999999999999","created_at":1634874339000000,"status":"ENABLED","balance":{"amount":10.00,"currency":"BRL"}}}'
dlt
bal 66666666-6666-4666-8666-666666666666   # continua -45.90 (do teste 11c)
```

✅ **Critério:** `timestamp: 0` → `InvalidTransactionEventException` → DLT; o saldo anterior
da conta permanece intacto.

---

## 12. Production readiness

```bash
# health com probes e indicador custom
curl -s localhost:8080/actuator/health | jq
curl -s localhost:8080/actuator/health/readiness | jq
curl -s localhost:8080/actuator/health/liveness | jq

# métricas
curl -s localhost:8080/actuator/prometheus | grep -E \
 'transactions_consumed_total|transaction_ingest_seconds|http_server_requests_seconds_count.*balances|resilience4j_circuitbreaker'

# logs estruturados (no container) — JSON ECS
LOG_FORMAT=ecs docker compose up -d app && docker compose logs app | tail -1 | jq .

# imagem de runtime builda e roda como não-root
docker build --target runtime -t ledger-service:mt .
docker run --rm ledger-service:mt id        # uid != 0
```

✅ **Critério:** `/actuator/health` agrega `accountBalancesDynamoDb` (GetItem sentinela) + probes
`liveness`/`readiness`; `/actuator/prometheus` expõe as métricas de ingestão e HTTP;
`LOG_FORMAT=ecs` produz log JSON; a imagem `runtime` builda, roda como usuário `app`
(uid ≠ 0) e tem `HEALTHCHECK`.

---

## Checklist final

| Requisito | Teste | OK |
|---|---|---|
| RN-ING-01 — validação de schema / DLQ | 7, 11a, 11d | ☐ |
| RN-ING-02 — ordenação / out-of-order | 4 | ☐ |
| RN-ING-03 — idempotência (duplicadas) | 5 | ☐ |
| RN-ING-04 — status não filtra | 6 | ☐ |
| RN-DAT-01 — modelo de dados | 8 | ☐ |
| RN-API-01 — contrato do GET | 1 | ☐ |
| RN-API-02 — conta inexistente → 404 | 2 | ☐ |
| RN-API-03 — UUID inválido → 400 | 3 | ☐ |
| RN-RNF-01 — leitura O(1) | 9 | ☐ |
| RN-RNF-02 — retry/backoff + circuit breaker + DLQ | 10a, 10b | ☐ |
| Além do happy path — duplicada / inválida / dependência fora | 5, 7, 10 | ☐ |
| µs, currency ISO 4217, overdraft, timestamp ≤ 0 | 11 | ☐ |
| Production readiness — health, métricas, logs, container | 12 | ☐ |

Para limpar as contas de teste: `make clean-containers` (zera DynamoDB e Redpanda) e
`make db-up kafka-up` de novo.
