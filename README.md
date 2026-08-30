# ledger-service — Consulta de Saldo (v2)

[![Build](../../actions/workflows/build.yml/badge.svg)](../../actions/workflows/build.yml)
[![Test & Coverage](../../actions/workflows/test.yml/badge.svg)](../../actions/workflows/test.yml)
[![Docker](../../actions/workflows/docker.yml/badge.svg)](../../actions/workflows/docker.yml)
[![CodeQL](../../actions/workflows/codeql.yml/badge.svg)](../../actions/workflows/codeql.yml)

Serviço de **consulta de saldo de contas** para um cenário de *core banking* de missão crítica:

1. **Ingestão** — consome o tópico Kafka `transacoes-financeiras-processadas`, valida cada
   evento e persiste a **foto** do saldo mais recente de cada conta no DynamoDB.
2. **Exposição** — `GET /balances/{accountId}` devolve o saldo mais atual, com leitura O(1).

> **Insight central:** o autorizador já envia `account.balance.amount` ("saldo mais atual")
> com `transaction.timestamp` em microssegundos em **toda** mensagem. O serviço **não
> recalcula saldo** — ele apenas guarda o snapshot mais recente por `timestamp`, de forma
> idempotente e resistente a mensagens fora de ordem, duplicadas e concorrentes.

---

## Sumário

- [Stack](#stack)
- [Arquitetura](#arquitetura)
- [Contrato da API](#contrato-da-api)
- [Rastreabilidade de requisitos](#rastreabilidade-de-requisitos)
- [Ingestão Kafka](#ingestão-kafka)
- [Modelagem no DynamoDB](#modelagem-no-dynamodb)
- [Concorrência e idempotência](#concorrência-e-idempotência)
- [Resiliência](#resiliência)
- [Observabilidade e production readiness](#observabilidade-e-production-readiness)
- [Como rodar](#como-rodar)
- [Configuração](#configuração)
- [Testes](#testes)
- [Decisões de Arquitetura (ADRs)](#decisões-de-arquitetura-adrs)
- [O que faria com mais tempo](#o-que-faria-com-mais-tempo)

---

## Stack

| Categoria | Tecnologia |
|-|-|
| Linguagem / Runtime | Kotlin 2.3.21 · Java 21 (Temurin) |
| Framework | Spring Boot 4.1 (Spring Framework 7), Spring MVC |
| Mensageria | Spring Kafka (broker: Redpanda) |
| Persistência | Amazon DynamoDB — AWS SDK for Java v2 (client low-level) |
| JSON | Jackson 3 (`tools.jackson`) |
| Resiliência | Resilience4j (circuit breaker + binder Micrometer) + Spring Kafka error handling + retry do SDK AWS |
| Observabilidade | Spring Boot Actuator, Micrometer + Prometheus, logs estruturados ECS |
| Testes | JUnit 5, Mockito, MockMvc, Konsist (teste de arquitetura), JaCoCo (gate ≥ 90%) |
| Build / Runtime | Gradle 9.5 (Kotlin DSL) · Docker + Docker Compose |

Base no *starter-kit* do desafio (arquitetura hexagonal, infra local, Makefile, gate de
cobertura). O módulo de exemplo `hello` do starter foi **removido** — o repositório contém
apenas a solução de Consulta de Saldo.

## Arquitetura

**Hexagonal (Ports & Adapters)** — o núcleo de negócio não conhece Kafka, DynamoDB nem Spring
MVC. A regra de dependência aponta sempre para o domínio e é validada em build por um teste
Konsist (`HexagonalArchitectureTest`).

**CQRS simplificado** — o fluxo Kafka é o *write side*; o DynamoDB é um **read model
pré-calculado**; o endpoint REST apenas lê o snapshot, sem regra de cálculo.

```
src/main/kotlin/com/ledger/
├── Application.kt         bootstrap Spring Boot
└── balance/
    ├── domain/           Money, AccountBalance, BalanceUpdateCommand, BalanceUpdateResult, EventTimestamp
    │   └── exception/    AccountNotFoundException, InvalidTransactionEventException
    ├── port/
    │   ├── input/        UpdateBalanceFromTransactionUseCase, GetAccountBalanceUseCase
    │   └── output/       AccountBalanceRepository (write), AccountBalanceProvider (read)
    ├── application/      UpdateBalanceFromTransactionService, GetAccountBalanceService
    └── adapter/
        ├── config/          TimeConfig (Clock)
        ├── input/web/       BalanceController, RestExceptionHandler, dto/BalanceResponse
        ├── input/kafka/     TransactionEventConsumer, TransactionEventMapper, TransactionsKafkaConfig,
        │                    dto/TransactionEventMessage
        └── output/dynamodb/ DynamoDbConfig, DynamoDbAccountBalanceRepository / Provider,
                             AccountBalanceItem, DynamoDbHealthIndicator, DynamoDbResilienceConfig
```

```mermaid
flowchart LR
    AUT[Autorizador de transações] --> K[/transacoes-financeiras-processadas/]
    K -->|consome| C[TransactionEventConsumer]
    C -->|valida RN-ING-01| M[TransactionEventMapper]
    M --> UC[UpdateBalanceFromTransactionService]
    UC -->|PutItem condicional| DB[(DynamoDB AccountBalances)]
    C -.->|schema inválido / falha permanente| DLT[/...DLT/]

    CLI[Cliente] -->|GET /balances/id| API[BalanceController]
    API --> RUC[GetAccountBalanceService]
    RUC -->|GetItem PK| DB
```

**Por onde começar no código:** o fluxo de ingestão entra em
`adapter/input/kafka/TransactionEventConsumer.consume()`; o de leitura em
`adapter/input/web/BalanceController.balance()`. A regra de negócio (last-write-wins) está em
`application/UpdateBalanceFromTransactionService` + a `ConditionExpression` de
`adapter/output/dynamodb/DynamoDbAccountBalanceRepository`.

## Contrato da API

### `GET /balances/{accountId}`

| Parâmetro | Local | Tipo | Regra |
|-|-|-|-|
| `accountId` | path | UUID | UUID válido — senão **400** |

**200 OK**
```json
{
  "id": "5b19c8b6-0cc4-4c72-a989-0c2ee15fa975",
  "owner": "315e3cfe-f4af-4cd2-b298-a449e614349a",
  "balance": { "amount": 183.12, "currency": "BRL" },
  "updated_at": "2025-07-04T12:02:44.589-03:00"
}
```

- `updated_at` — ISO-8601 com offset e **sempre 3 casas de milissegundo** (`yyyy-MM-dd'T'HH:mm:ss.SSSXXX`).
  **Computado na gravação a partir de `transaction.timestamp`** (tempo do evento que produziu o
  saldo) e persistido; renderizado em `America/Sao_Paulo` (configurável por `BALANCE_TIMESTAMP_ZONE`).
- `balance.amount` — `BigDecimal` ponta a ponta; a escala do evento é preservada (`183.12`
  permanece `183.12`).

**Erros** — corpo padronizado RFC 7807 (`application/problem+json`):

| Situação | Status |
|-|-|
| `accountId` não é UUID (RN-API-03) | 400 |
| conta sem snapshot (RN-API-02) | 404 |
| DynamoDB indisponível / circuit aberto | 503 |
| erro inesperado | 500 |

## Rastreabilidade de requisitos

Cada regra → onde é implementada → como verificar (teste automatizado · seção do
[`docs/manual-tests.md`](docs/manual-tests.md)). Caminhos relativos a
`src/main/kotlin/com/ledger/balance/`.

| Requisito | Implementação | Verificação |
|-|-|-|
| **RN-ING-01** validação de schema → DLT | `adapter/input/kafka/TransactionEventMapper` · `TransactionsKafkaConfig` (não-retryável) | `TransactionEventMapperTest` · `TransactionsKafkaErrorHandlingIntegrationTest` (poison → DLT sem retry) · manual §7, §11a, §11d |
| **RN-ING-02** ordenação / out-of-order | `adapter/output/dynamodb/DynamoDbAccountBalanceRepository` (`ConditionExpression`) · `application/UpdateBalanceFromTransactionService` | `UpdateBalanceFromTransactionServiceTest` (converge fora de ordem) · `DynamoDbAccountBalanceRepositoryTest` · `DynamoDbAccountBalanceIntegrationTest` (50 writers concorrentes) · manual §4 |
| **RN-ING-03** idempotência (duplicadas) | mesma escrita condicional (`<` estrito) → `BalanceUpdateResult.SKIPPED_STALE_OR_DUPLICATE` | `UpdateBalanceFromTransactionServiceTest` · `DynamoDbAccountBalanceRepositoryTest` (`ConditionalCheckFailedException` sem lançar) · manual §5 |
| **RN-ING-04** status não filtra | `TransactionEventMapper` / `application` (sem branch por status) | `UpdateBalanceFromTransactionServiceTest` (APPROVED/DECLINED/REJECTED) · manual §6 |
| **RN-DAT-01** modelo de dados | `adapter/output/dynamodb/AccountBalanceItem` (`balanceAmount` `S`, `lastTransactionTimestamp` `N`) · `infra/dynamodb/seed.sh` (PK + GSI `owner-index`) | `DynamoDbAccountBalanceRepositoryTest` / `...ProviderTest` (round-trip, tipos) · manual §8 |
| **RN-API-01** contrato do GET | `adapter/input/web/BalanceController` · `dto/BalanceResponse` (`updated_at` `.SSSXXX`) | `BalanceControllerTest` (shape exato, escala, formato) · manual §1 |
| **RN-API-02** conta inexistente → 404 | `application/GetAccountBalanceService` · `adapter/input/web/RestExceptionHandler` | `BalanceControllerTest` · `RestExceptionHandlerTest` · manual §2 |
| **RN-API-03** UUID inválido → 400 | `BalanceController` (`@PathVariable UUID`) · `RestExceptionHandler` | `BalanceControllerTest` · manual §3 |
| **RN-RNF-01** leitura O(1) | `adapter/output/dynamodb/DynamoDbAccountBalanceProvider` (`GetItem` na PK) | `DynamoDbAccountBalanceProviderTest` · manual §9 |
| **RN-RNF-02** retry/backoff + DLQ + circuit breaker | `adapter/input/kafka/TransactionsKafkaConfig` (backoff + DLT) · `adapter/output/dynamodb/DynamoDbConfig` (retry + timeouts do SDK) · `DynamoDbResilienceConfig` (breaker no read) · `RestExceptionHandler` (503) | `TransactionsKafkaErrorHandlingIntegrationTest` (transiente → retry → DLT) · `DynamoDbResilienceConfigTest` · `RestExceptionHandlerTest` · manual §10 |

## Ingestão Kafka

Tópico `transacoes-financeiras-processadas`. Exemplo de mensagem (o `value`; a `key` é o
`account.id`):

```json
{
  "transaction": {
    "id": "8e8ae808-b154-48b5-9f3e-553935cc4543",
    "type": "CREDIT",
    "amount": 97.07,
    "currency": "BRL",
    "status": "APPROVED",
    "timestamp": 1751641364589998
  },
  "account": {
    "id": "5b19c8b6-0cc4-4c72-a989-0c2ee15fa975",
    "owner": "315e3cfe-f4af-4cd2-b298-a449e614349a",
    "created_at": 1634874339000000,
    "status": "ENABLED",
    "balance": { "amount": 183.12, "currency": "BRL" }
  }
}
```

Persistimos `account.balance` como está (não recalculamos); `transaction.timestamp` (µs) é o
watermark de ordenação.

**Regras aplicadas:**

- **RN-ING-01 — validação de schema.** `TransactionEventMapper` exige todos os campos
  obrigatórios de `transaction` (`id`, `type`, `amount`, `currency`, `status`, `timestamp`) e
  `account` (`id`, `owner`, `created_at`, `status`, `balance.amount`, `balance.currency`),
  presentes e parseáveis; ainda no mapper, `transaction.timestamp` tem de ser positivo
  (epoch-micros) e `transaction.currency` tem de casar `^[A-Z]{3}$` (mesmo check sintático do
  `Money`). Falha → `InvalidTransactionEventException` → **DLT**, offset avança.
- **RN-ING-02 — ordenação / out-of-order.** Escrita condicional atômica no DynamoDB
  (`attribute_not_exists(accountId) OR lastTransactionTimestamp < :ts`).
- **RN-ING-03 — idempotência.** `timestamp` igual ou menor → a condição falha suavemente
  (`ConditionalCheckFailedException` capturada) → mensagem ignorada, **sem erro de aplicação**.
- **RN-ING-04 — status não é filtro.** `APPROVED`, `DECLINED` e `REJECTED` atualizam a foto do
  saldo e o `updated_at`, desde que o `timestamp` avance. O `status` é persistido como atributo.
- **`timestamp` em microssegundos.** Convertido via `Instant.EPOCH.plus(µs, MICROS)`
  (`EventTimestamp`) — tratar como millis jogaria a data para um futuro absurdo (~ano 57000).

Consumo: *container factory* dedicado (`transactionsKafkaListenerContainerFactory`),
`ack-mode: RECORD` (offset commitado só após sucesso ou no-op idempotente), `max-poll-records`
limitado para criar back-pressure em vez de acumular in-flight até OOM. `concurrency` vem de
`KAFKA_LISTENER_CONCURRENCY` (**default `1`**) — em produção, setar igual ao nº de partições
do tópico para paralelismo por conta.

## Modelagem no DynamoDB

Tabela **`AccountBalances`** — um item por conta.

| Atributo | Tipo | Papel |
|-|-|-|
| `accountId` | S (UUID) | **Partition key** — `GetItem` direto no `GET`, O(1) |
| `ownerId` | S (UUID) | titular |
| `balanceAmount` | **S** (`BigDecimal.toPlainString`) | saldo atual (snapshot do evento) |
| `balanceCurrency` | S | ISO 4217 |
| `accountStatus` | S | `ENABLED` / `DISABLED` |
| `lastTransactionId` | S (UUID) | auditoria da última transação aplicada |
| `lastTransactionTimestamp` | N (µs epoch) | **watermark de concorrência** |
| `updatedAt` | S (ISO-8601 `-03:00`, ms fixo `.SSS`) | computado de `lastTransactionTimestamp` na gravação; devolvido no GET |
| `ingestedAt` | S (ISO-8601 UTC) | wall-clock da gravação — só observabilidade |

- **Sem sort key** — o domínio é "estado mais recente por conta" (upsert de foto, não append
  de histórico). Ponto de acesso único: `accountId`.
- **GSI `owner-index`** (PK `ownerId`, `KEYS_ONLY`) — criado no seed como modelagem
  *forward-looking* (listar contas de um titular sem `Scan`); **não usado** pelos endpoints atuais.
- **`balanceAmount` como `S` (string), não `N`** — o DynamoDB **remove zeros à direita** de
  números (`100.00` → `100`), o que silenciosamente perde a escala de um valor monetário.
  Guardar como string preserva a representação exata; não há query/condição sobre o valor,
  então nada se perde. O watermark `lastTransactionTimestamp` continua `N` (inteiro, sem esse
  problema, e precisa ser numérico para a comparação da escrita condicional).
- **Billing `PAY_PER_REQUEST`** (on-demand) — adequado a tráfego 24/7 imprevisível; provisioned
  + auto scaling seria a alternativa para volume previsível.
- **Distribuição de partição** — `accountId` é UUID, naturalmente uniforme; sem *hot partitions*
  a menos que uma conta específica concentre milhares de tps (ver ADRs).

## Concorrência e idempotência

Fonte da verdade: `account.balance.amount` (snapshot) + `transaction.timestamp` (µs, watermark).

A escrita é um **único `PutItem` condicional e atômico** —
`attribute_not_exists(accountId) OR lastTransactionTimestamp < :ts` — executado pela engine do
DynamoDB. Isso garante **monotonicidade por tempo de evento** mesmo com:

- entrega duplicada (at-least-once do Kafka);
- ordem trocada (mensagens da mesma conta em partições diferentes / múltiplos consumidores);
- gravações concorrentes de vários pods.

Sem *read-before-write* na aplicação → sem janela de corrida, sem *lost updates*, sem I/O extra.
Um `ConditionalCheckFailedException` é o caminho esperado (stale/duplicado) — devolvido como
`SKIPPED_STALE_OR_DUPLICATE`, contado em métrica, logado em `DEBUG`.

**Empate** (µs idênticos, transações diferentes — probabilidade ínfima): "primeiro entregue
vence"; extensão possível = desempate lexical por `transactionId` na condição.

**Alternativas rejeitadas:** read-modify-write com comparação na app (corrida); optimistic
locking por versão (não mapeia ordem por tempo de evento); somar CREDIT/DEBIT para derivar
saldo (exigiria exactly-once + ordenação total).

## Resiliência

| Ponto | Mecanismo |
|-|-|
| DynamoDB transiente (throttling / 5xx / timeout) na ingestão | retry do SDK AWS (*standard*, backoff + jitter) → error handler do Kafka com `ExponentialBackOffWithMaxRetries` → **DLT** após esgotar (RN-RNF-02) |
| Mensagem inválida (schema / JSON) | não-retryável → **DLT** direto, offset avança (sem *poison pill*) |
| Chamada ao DynamoDB pendurando | `apiCallTimeout` / `apiCallAttemptTimeout` explícitos no client |
| DynamoDB fora **ou lento** no path de **leitura** | Resilience4j **circuit breaker** (abre por taxa de falha **ou** de chamadas lentas > 1 s) → `GET` falha rápido com **503** em vez de acumular timeouts; métricas expostas em `resilience4j_circuitbreaker_*` |
| Shutdown | `server.shutdown: graceful` — listener para de puxar e termina o in-flight |

> O path de **escrita** deliberadamente não usa circuit breaker: lá o backoff + DLT do Kafka
> já fazem *load shedding* seguro; um breaker só empurraria mensagens para a DLT mais rápido.

## Observabilidade e production readiness

- **Actuator** — `/actuator/health` (grupos `liveness`/`readiness`), `/actuator/prometheus`,
  `/actuator/metrics`, `/actuator/info`. Health customizado `accountBalancesDynamoDb` — um
  `GetItem` barato numa chave sentinela (`accountId = "__health__"`) que nunca existe: o
  round-trip prova conectividade sem o custo de um `DescribeTable` a cada scrape.
- **Métricas:**
  - *Caminho de leitura* — sem métrica custom: o Actuator já instrumenta
    `http_server_requests_seconds{uri="/balances/{accountId}",status,outcome}` (com histograma
    p95/p99 ligado em `application.yaml`). O controller fica um adapter de 1 linha.
  - *Caminho de ingestão* (não há equivalente nativo) — `transactions_consumed_total{status,outcome}`
    (`outcome ∈ applied | ignored | rejected`; rejeições carregam `reason ∈ json | schema`) e
    `transaction_ingest_seconds` (parse + map + escrita condicional de uma mensagem), no consumer.
  - binders do Micrometer: **circuit breaker** (`resilience4j_circuitbreaker_*` — estado,
    taxa de falha, taxa de chamadas lentas — via `TaggedCircuitBreakerMetrics`), consumer lag, JVM.
- **Logs estruturados** — `LOG_FORMAT=ecs` (JSON nativo do Boot 4) nos containers; plano local.
  Na ingestão, MDC com `accountId`, `transactionId`, `kafka.partition`, `kafka.offset`; fluxo
  normal em `DEBUG`, stale/duplicado em `DEBUG` + métrica (nunca `INFO`/`WARN` por mensagem —
  a 50k tps congelaria o I/O de log). Erros da API saem no `RestExceptionHandler` (o 404 já
  carrega o `accountId` no corpo RFC 7807).
- **Container** — imagem multi-stage, usuário não-root, `MaxRAMPercentage`, `HEALTHCHECK`
  batendo em `/actuator/health/readiness`.

## Como rodar

Pré-requisito: **Docker** (com Compose). `make help` lista todos os alvos.

```bash
make up                                    # app + DynamoDB + Redpanda + seeds (cria tabela AccountBalances + tópicos)
#   o seed já insere 4 contas de demonstração (infra/dynamodb/account-balances-seed.json)
curl -s localhost:8080/balances/5b19c8b6-0cc4-4c72-a989-0c2ee15fa975 | jq
# -> {"balance":{"amount":183.12,"currency":"BRL"}, "updated_at":"2025-07-04T12:02:44.589-03:00", ...}

make kafka-produce-sample                  # eventos determinísticos p/ essa conta (canônico + duplicata + out-of-order)
curl -s localhost:8080/balances/5b19c8b6-0cc4-4c72-a989-0c2ee15fa975 | jq '.balance.amount'
# -> 77.10  (evento DECLINED mais novo vence; duplicata e stale são ignorados)

make kafka-produce-transactions-events TOPIC=transacoes-financeiras-processadas COUNT=200   # carga aleatória
curl -s localhost:8080/actuator/prometheus | grep -E 'transactions_consumed|http_server_requests_seconds_count.*balances'
make kafka-consume TOPIC=transacoes-financeiras-processadas.DLT                              # inspecionar a DLQ
make stop
```

Consoles: app `:8080` · DynamoDB Admin `:8001` · Redpanda Console `:8081`.
Requests prontos em [`http/balances.http`](http/balances.http) (IntelliJ HTTP Client / REST
Client do VS Code, ou `make http`).

## Configuração

Tudo por env var, com default para dev local (`application.yaml` é a fonte da verdade). O
`docker-compose.yml` sobrescreve para os hostnames dos containers.

| Variável | Default | Descrição |
|-|-|-|
| `DYNAMODB_ENDPOINT` | `http://localhost:8000` | endpoint do DynamoDB |
| `DYNAMODB_REGION` | `us-east-1` | região (fake em local) |
| `ACCOUNT_BALANCES_TABLE` | `AccountBalances` | tabela do read model |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:19092` | broker Kafka/Redpanda |
| `TRANSACTIONS_TOPIC` | `transacoes-financeiras-processadas` | tópico de entrada |
| `TRANSACTIONS_DLT_TOPIC` | `transacoes-financeiras-processadas.DLT` | dead-letter |
| `TRANSACTIONS_CONSUMER_GROUP_ID` | `balance-transactions-consumer` | consumer group da ingestão |
| `KAFKA_LISTENER_CONCURRENCY` | `1` | threads do listener — **setar = nº de partições em prod** |
| `KAFKA_MAX_POLL_RECORDS` | `100` | teto de registros por poll (back-pressure) |
| `TRANSACTIONS_RETRY_INITIAL_MS` | `500` | backoff inicial do error handler |
| `TRANSACTIONS_RETRY_MULTIPLIER` | `2.0` | fator do backoff exponencial |
| `TRANSACTIONS_RETRY_MAX_MS` | `30000` | teto do intervalo de backoff |
| `TRANSACTIONS_RETRY_MAX_RETRIES` | `8` | tentativas antes de mandar para a DLT |
| `BALANCE_TIMESTAMP_ZONE` | `America/Sao_Paulo` | zona usada para renderizar `updated_at` |
| `LOG_FORMAT` | *(vazio = texto)* | `ecs` para log JSON estruturado (usado nos containers) |
| `LOG_LEVEL_APP` | `INFO` | nível de log de `com.ledger` |

O circuit breaker do read path é montado programaticamente em
`adapter/output/dynamodb/DynamoDbResilienceConfig` (janela 20, 50% de falha, 50% de chamadas
lentas > 1 s). O histograma de latência HTTP fica em `application.yaml`
(`management.metrics.distribution`).

## Testes

Pirâmide de testes: base larga de unitários (rápidos, sem infra, no gate) + uma casca fina
de integração contra infra real (fora do `check`).

```bash
make test               # unitários + gate de cobertura ≥ 90% (JaCoCo), sem infra
make integration-test    # sobe DynamoDB Local + Redpanda e roda ./gradlew integrationTest
```

Roteiro de aceitação manual (mensagem para publicar + `curl` para validar cada RN-*):
[`docs/manual-tests.md`](docs/manual-tests.md).

**Unitários** (`src/test`):

| Camada | Casos |
|-|-|
| Domínio | precisão `BigDecimal` sem normalização de escala · conversão µs→`Instant`/ISO (não millis) · invariantes de `Money` / `EventTimestamp` |
| Aplicação | aplica evento novo · **ignora** stale (out-of-order) · **ignora** duplicado · converge para o snapshot de maior `timestamp` fora de ordem · `APPROVED`/`DECLINED`/`REJECTED` todos aplicam (RN-ING-04) · `timestamp ≤ 0` rejeitado · conta inexistente → `AccountNotFoundException` |
| Adapter DynamoDB | `PutItem` monta a `ConditionExpression` e os `ExpressionAttributeValues` corretos · `ConditionalCheckFailedException` → `SKIPPED_STALE_OR_DUPLICATE` (sem lançar) · falha transiente (throttling) **propaga** para o error handler · `GetItem` mapeia item↔domínio · item ausente → `null` · item corrompido (atributo faltando) → `IllegalStateException` explícita · health indicator UP/DOWN (GetItem sentinela) |
| Adapter Web | `MockMvc`: 200 com shape/campos exatos e `updated_at` `-03:00` · `amount` serializado sem alterar escala · 404 `problem+json` · 400 UUID inválido · 405 método não suportado · handler 400/404/503/500 |
| Adapter Kafka | mapper RN-ING-01 (cada campo obrigatório ausente → mensagem precisa · UUID inválido · currency inválida · `transaction.currency` minúscula · `transaction.timestamp` 0 / -1) · consumer parseia, delega, conta métricas por `outcome` · schema/JSON inválido propaga (→ DLT) · headers ausentes toleradas |
| Arquitetura | Konsist valida a direção de dependência do hexágono e "domínio sem Spring" |

**Integração** (`src/integrationTest`, infra real via `make integration-test`):

- `DynamoDbAccountBalanceIntegrationTest` — escrita condicional contra tabela real: evento
  novo aplica, stale/duplicado é recusado; **50 writers concorrentes** com timestamps
  embaralhados convergem para `max(timestamp)`; round-trip de todos os campos.
- `TransactionEventConsumerIntegrationTest` — contexto Spring real + broker Redpanda real:
  publica o payload canônico e valida o snapshot mapeado (precisão decimal e `updated_at`).

**Carga** (`infra/loadtest/`, só `bash` + `rpk` via container):

```bash
make kafka-produce-load                 # M=1000 contas, N=100000 eventos
M=50000 N=1000000 make kafka-produce-load
```

Publica N eventos de transação para M contas, **embaralhados** (timestamp mais antigo
chegando depois do mais novo) + ~`N/25` duplicatas exatas. Sem espera, sem asserção —
inspeção por `/actuator/prometheus` (`transactions_consumed_total{outcome}`), console do
DynamoDB Admin ou `GET /balances/{id}`. A corretude do last-write-wins sob esse tráfego é
verificada pelos testes automatizados. Detalhes em
[`infra/loadtest/README.md`](infra/loadtest/README.md).

## Decisões de Arquitetura (ADRs)

| # | Decisão | Motivador |
|-|-|-|
| 1 | **Não recalcular saldo** — persistir o snapshot `account.balance` do evento | recalcular exigiria exactly-once + ordenação total; o autorizador já entrega o saldo vigente |
| 2 | **Escrita condicional lock-free** (`PutItem` + condition expression) | resolve race condition e out-of-order sem lock distribuído nem leitura prévia; 1 I/O |
| 3 | **Persistir `DECLINED` / `REJECTED`** (RN-ING-04) | mantém `updated_at` e a timeline da conta íntegros; ordenação por `timestamp` protege a corretude |
| 4 | **PK = `accountId`, sem sort key** | `GetItem` O(1) no GET; tabela dedicada a saldo atual não precisa de histórico |
| 5 | **Kafka particionado por `account.id`** (key da mensagem) | ordena eventos da mesma conta dentro da partição; a escrita condicional cobre o caso de o produtor não fazer keying |
| 6 | **Leitura eventualmente consistente** no GET (`ConsistentRead=false`) | o dado já é assíncrono (Kafka→Dynamo); consistência forte custaria 2× RCU + latência sem ganho |
| 7 | **`ack-mode: RECORD`** (commit manual por registro) | evita perda de evento em crash entre o poll e a gravação (at-least-once) |
| 8 | **DLT em vez de bloquear a partição** | mensagem inválida ou falha permanente não vira *poison pill* |
| 9 | **Circuit breaker só no read path** | no ingest o backoff + DLT já fazem load shedding; breaker lá só aceleraria a DLT |
| 10 | **`application` usa stereotypes Spring (`@Service`) e `@Value`** (mesma convenção do starter-kit); `domain` e `port` ficam 100% livres de framework | pragmatismo: a camada de casos de uso já vive dentro do processo Spring; a fronteira que importa (direção de dependência + `domain` sem Spring) é garantida em build pelo `HexagonalArchitectureTest` |

## O que faria com mais tempo

> Análise honesta de bordas e cenários adversos (com *quando* cada mitigação vale a pena) em
> [`docs/limitations.md`](docs/limitations.md).

- **Currency ISO 4217 completa** — hoje `transaction.currency` e `account.balance.currency` só
  passam pelo check sintático `^[A-Z]{3}$`; falta validar contra a lista oficial de códigos.
  Não há cross-check `transaction.currency` × `account.balance.currency`: uma transação em moeda
  diferente do saldo da conta é FX legítimo.
- **Store de idempotência com TTL** (`transactionId` processados) para desempate fino em µs
  idênticos e auditoria de replays.
- **Resilience4j via Spring Boot starter** (`@CircuitBreaker`/`@Retry` declarativos) quando o
  starter compatível com Boot 4 estiver disponível — hoje uso os módulos *core*.
- **Schema Registry + Avro/Protobuf** no tópico, com contrato versionado.
- **Teste ponta a ponta de ingestão** (produz no Kafka → *polling* em `GET /balances/{id}`
  até 200 → valida corpo), fechando o ciclo Kafka→DynamoDB→API num único IT.
- **Testes de caos** (derrubar o DynamoDB no meio da ingestão e sob a carga do
  `infra/loadtest/`), medindo recuperação, comportamento do circuit breaker e volume na DLT.
- **CI para o harness de carga** (`infra/loadtest/`), hoje disparado manualmente.
- **Replay controlado da DLT** — um endpoint/job de reprocessamento que, após a correção da
  causa raiz, re-publica as mensagens de `...DLT` de volta no tópico principal (com limite de
  taxa e corte por janela de tempo). Hoje o budget de retry transiente
  (`max-retries: 8`, `max-interval-ms: 30000`) é um tradeoff deliberado — dimensionado para uma
  indisponibilidade curta "passar batido" sem mandar tudo para a DLT; uma interrupção mais
  longa ainda cai na DLT e depende desse replay.
- **`owner-index`** exposto num endpoint paginado (`GET /owners/{ownerId}/balances`).
- **Tracing distribuído** (OpenTelemetry) correlacionando consumo → gravação → leitura.
- **Connection pool do SDK** e limite de in-flight explicitamente tunados por perfil de carga.
- **Autoscaling / provisioned capacity** com alarmes de throttling; *write sharding* para
  eventuais contas *hot* (sufixo de shard no `accountId` com *scatter-gather* na leitura).
