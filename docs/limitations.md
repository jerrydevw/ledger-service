# Limitações conhecidas e cenários adversos

Análise honesta de onde a implementação atual pode se comportar mal — atendendo ao
"documente o que poderia ser implementado com os motivadores" do enunciado. Cada item:
**cenário → comportamento atual → quando é (e quando não é) problema → mitigação**.

A corretude do fluxo feliz + os corner cases pedidos (duplicadas, fora de ordem, conta
inexistente) estão cobertos por testes; isto aqui é o mapa das bordas.

---

## 1. Timestamp do autorizador não-monotônico / clock skew → conta congelada

**Comportamento atual.** Toda a ordenação depende de `transaction.timestamp` ser
monotônico por conta. `EventTimestamp` só rejeita `<= 0` — **sem limite superior**.

- Skew entre instâncias do autorizador (NTP ruim, VM pausada) pode carimbar um evento
  realmente mais novo com timestamp menor → a escrita condicional o descarta como stale.
- Um salto grande **pra frente** (bug de unidade, TZ errado) faz o serviço gravar aquele
  saldo e **rejeitar todo evento real seguinte** da conta até o relógio de parede alcançar
  — silenciosamente (`SKIPPED_STALE_OR_DUPLICATE`, sem erro, sem DLT).

**Quando importa.** Prod real com frota de autorizadores e clocks imperfeitos.
**Quando não.** Autorizador com fonte de tempo única confiável ou sequence number monotônico.

**Mitigação.** Rejeitar/quarentenar `transaction.timestamp > agora + margem` (ex. 5 min) →
DLT com `reason` próprio + alerta. Skew sub-segundo entre instâncias: aceitar e documentar
(raramente inverte a ordem real de dois eventos da mesma conta). Ideal: usar sequence number
por conta se o autorizador fornecer.

## 2. `account.balance.amount` é confiado cegamente

**Comportamento atual.** Persistimos o valor que vier (com timestamp mais novo). `Money` só
valida o formato da currency, não a sanidade do valor. Um valor corrompido upstream
(`-10^12`, `10^30`) sobrescreve o saldo bom e é servido ao cliente.

**Quando importa.** Qualquer bug/corrupção/injeção upstream.
**Quando não.** Autorizador plenamente confiável e validado — ele é o *system of record*.

**Mitigação.** **Não** usar teto de negócio (rejeitaria PJ com R$ 50 mi, overdraft legítimo).
Duas camadas: (a) guarda **estrutural** no `Money.init` — rejeitar precisão `> 20` dígitos
significativos ou escala `> 8` (impossível ser saldo real, sem risco de falso-negativo) →
DLT; (b) envelope **soft** — métrica/alerta quando o valor muda de sinal ou salta ordens de
grandeza vs. o anterior, **sem bloquear**. Tudo atrás de config.

## 3. RN-ING-04 — confiar no `balance` de eventos `DECLINED` / `REJECTED`

**Comportamento atual.** Aplicamos o snapshot de qualquer status. Premissa do enunciado:
toda mensagem carrega o saldo atual.

**Risco.** Se o caminho de rejeição do autorizador não popula `account.balance` com o mesmo
frescor do `APPROVED` (echo de um valor em cache, replica atrasada) e o evento `REJECTED`
chega com timestamp mais novo que o último `APPROVED`, sobrescrevemos o saldo correto com um
defasado.

**Quando importa.** Se o upstream não garante frescor do `balance` em eventos não-aprovados.
**Quando não.** Tomando o enunciado ao pé da letra.

**Mitigação.** Config `transactions.trust-balance-from` (default `APPROVED,DECLINED,REJECTED`)
— trocar para `APPROVED` apenas passa a usar o *amount* só de aprovações, ainda avançando
`lastTransactionTimestamp`/`updatedAt` de qualquer status (o watermark continua correto).
Mudança de uma env var, sem deploy de código.

## 4. DLT sem replay automático + outage maior que o budget de retry

**Comportamento atual.** Falha transiente → retry do SDK → `DefaultErrorHandler` com backoff
(`max-retries: 8`, `max-interval: 30s` ≈ minutos por registro) → esgota → `...DLT` →
offset commita. **Nada consome a DLT.**

- Blip curto (< budget): passa reto, nada dead-letterado.
- Outage sustentado (minutos+): enxurrada de eventos vai pra DLT; ao recuperar, os novos
  processam, mas os da DLT **não** — essas contas ficam velhas até um evento novo chegar.

**Mitigação.** (a) Job/endpoint de replay **rate-limited** que reconsome `...DLT` e
republica no tópico principal (a escrita condicional torna idempotente); replay só de
exceções transientes (header `kafka_dlt-exception-fqcn`), deixar `InvalidTransactionEventException`
para análise humana. (b) **Stop-the-line**: circuit breaker no *write path* que **pausa o
listener** quando o DynamoDB está hard-down — eventos ficam no tópico (retido, recuperável
por offset) em vez de dead-letter em massa. (c) **Alertar em profundidade e taxa de
crescimento da DLT** — DLT crescendo é incidente, não log.

## 5. Lag sustentado maior que a taxa de dreno no pico

**Comportamento atual.** `concurrency` = nº de partições, 1 thread por partição, `PutItem`
condicional ~2–5ms. Teto ≈ `min(threads totais, partições) / latência_escrita`. Mais
instâncias não ajudam além de `partições` threads.

**Cenário.** Dia de folha: autorizador a 10k eventos/s, tópico com 3 partições → dreno
~1–2k/s → lag cresce ~8k/s → em 10 min, ~5M de lag → `GET` devolve saldo de minutos atrás.
"Alto volume" é explícito no enunciado.

**Mitigação.** **Dimensionar partições para o pico no design** (30–60; aumentar depois é
caro) + instâncias/threads que as cubram + autoscale do consumer por lag (KEDA). Somar o
cache de watermark (item 6) para cortar escrita inútil. SLO explícito de staleness + alerta
por *burn rate* de lag. Fórmula a documentar:
`tps_sustentado ≈ min(threads, partições) / latência_média_de_escrita`.

## 6. ~97% do WCU gasto em no-op

**Comportamento atual.** A escrita condicional consome **1 WCU mesmo quando a condição
falha**. No load test: ~508k `ignored` vs ~12k `applied` → ~97% do WCU desperdiçado
(timestamps embaralhados + duplicatas; tráfego real tem razão menor mas ainda relevante:
redelivery at-least-once, restart do consumer, out-of-order entre partições sem key).

**Quando importa.** Alto volume + capacidade provisionada + sensibilidade a custo.
**Quando não.** On-demand a volume baixo — ruído.

**Mitigação.** Cache **por-instância** `accountId → maior timestamp já visto/escrito`
(`Caffeine`, `maximumSize` limitado). Antes do `PutItem`: se `incoming <= cached`, pular a
escrita (no-op garantido) e só registrar a métrica. **Cache seguro** — a corretude nunca
depende dele: miss cai na escrita condicional; ele só suprime escritas que o próprio
DynamoDB rejeitaria. Não substitui a escrita condicional (que continua sendo a garantia
para o caso cross-instância / miss / concorrente).

## 7. Empate em microssegundos idênticos

**Comportamento atual.** Condição `<` estrita. Duas transações **distintas** da mesma conta
no mesmo µs → a processada primeiro vence, a outra vira `SKIPPED_STALE_OR_DUPLICATE`.

**Quando importa.** Autorizador com resolução real de ms (padding de zeros), processamento
em batch, conta de altíssima frequência.
**Quando não.** Resolução real de µs + taxa por conta baixa → colisão desprezível.

**Mitigação.** Métrica que conta `incoming.ts == stored.ts && incoming.txId != stored.txId`
para saber se acontece. Se acontecer: desempate na condição —
`#ts < :ts OR (#ts = :ts AND #txId < :txId)`. Torna o resultado **determinístico**
(mesmo input → mesmo output independente da ordem de processamento), não necessariamente
"correto" (a ordem lexical de UUID não tem relação semântica).

## 8. Circuit breaker por-instância → *flapping* em falha cinza

**Comportamento atual.** O breaker `dynamodb-read` é in-process, por instância de API. Cada
um abre/fecha pela própria janela de chamadas.

**Cenário.** DynamoDB parcialmente degradado (~40% timeout): instância A pega chamadas ruins
→ abre → 503 em tudo; instância B pega chamadas boas → fica fechada → 200. Cliente atrás do
LB recebe sucesso/falha inconsistente.

**Mitigação.** Aceitar — fail-fast nas instâncias afetadas ainda é melhor que pendurar; o
retry do cliente acha (probabilisticamente) uma instância sã. Reduzir `apiCallAttemptTimeout`
(hoje 800ms) → o breaker reflete a realidade mais rápido, menos divergência. Se houver
service mesh, deixar o *outlier detection* dele (consistente entre instâncias). **Não**
construir estado de breaker compartilhado (split-brain, complexidade). O breaker protege a
*sua* instância, não o DynamoDB — por-instância é o escopo certo pra isso.

## 9. Read path sem backpressure

**Comportamento atual.** `GET /balances` sem rate limit, sem bulkhead, sem limite de
concorrência.

**Cenário.** Cliente em loop a 50k rps numa conta → threads do Tomcat esgotam → outros
endpoints (health incluso) famintos → pod morto → cascata. Ou stampede numa conta quente
faz *throttle* daquela partição do DynamoDB.

**Mitigação.** Rate limit no **API gateway** (lugar certo, per-client). In-app: **bulkhead**
(resilience4j, semáforo) na chamada de leitura — teto de concorrência, excesso rejeitado
rápido com 429/503. **Request coalescing** (single-flight) por conta — 500 requisições
concorrentes na mesma conta = 1 chamada ao DynamoDB. Bounda o blast radius de qualquer spike.

## 10. `updated_at`: risco de DST/tzdata + frescor de pipeline não exposto

**10a — DST / tzdata.** Guardamos a **string formatada** (`...-03:00`) no DynamoDB **e**
recalculamos na resposta, ambas de `BALANCE_TIMESTAMP_ZONE` + tzdata da JVM. Brasil sem
horário de verão desde 2019. Se voltar (decisão política), ou durante rolling deploy com
tzdata divergente entre instâncias, o mesmo instante é formatado com offsets diferentes →
`updated_at` inconsistente para o mesmo saldo.

*Mitigação:* guardar `updatedAt` como instante **UTC / epoch** (ou não guardar — derivar de
`lastTransactionTimestamp` na leitura) e formatar na zona de exibição **só na borda**, de
uma config única. Mantém o contrato `-03:00`, remove a inconsistência.

**10b — frescor do pipeline.** `updated_at` é *tempo de evento* (relógio do autorizador). O
cliente não sabe quão atrás **o nosso** pipeline está — `agora - updated_at` confunde "saldo
não mudou" com "consumer atrasado".

*Mitigação:* expor `ingestedAt` (já armazenado, wall-clock da gravação) como campo opcional
ou header `X-Balance-Ingested-At`. Barato, alto valor diagnóstico.

## 11. Config drift entre instâncias

**Comportamento atual.** Config por env em cada instância. Durante rolling deploy, pods
antigos e novos convivem com config potencialmente diferente.

**Cenário.** Mudar `BALANCE_TIMESTAMP_ZONE` → por minutos, metade da frota renderiza
`updated_at` diferente. Mudar `TRANSACTIONS_RETRY_*` → comportamento de DLT inconsistente na
janela.

**Mitigação.** Fonte única (ConfigMap / AppConfig) + tratar mudança de config como deploy
completo. A correção do item 10a torna o único valor de verdade sensível a consistência (a
zona) *render-only*, logo seguro. O resto (`retry.*`, `concurrency`) é baixo risco numa
janela curta.

## 12. Startup concorrente de N instâncias

**Comportamento atual.** A app **não** cria tabela/tópico (correto) — assume que existem. O
`dynamodb-seed`/`redpanda-seed` do compose é só para dev local.

**Risco.** Em prod, se a criação de infra ficasse a cargo da app, N instâncias correriam no
`CreateTable`. As *demo rows* do seed (`account-balances-seed.json`) **não** podem rodar em
prod.

**Mitigação.** Tabela / GSI / tópicos / DLT / alarmes / IAM provisionados por **IaC**
(Terraform/CDK). A app é stateless, assume dependências prontas, e o *readiness probe*
segura o tráfego até estarem. Documentar que `infra/` é dev-local.

## 13. Health check prova conectividade de leitura, não saúde de escrita

**Comportamento atual.** `DynamoDbHealthIndicator` faz `GetItem` numa key sentinela. Prova:
rede + auth + tabela existe + leitura OK. **Não** prova: escrita funciona, tabela tem
capacidade de escrita, consumer está acompanhando.

**Cenário.** DynamoDB read-OK mas write-throttled → health `UP`, readiness `UP`, LB manda
tráfego, leituras funcionam — enquanto a ingestão falha silenciosamente e dead-letter cresce.

**Mitigação.** Contribuinte de health separado para ingestão ("última escrita bem-sucedida
< N s" / "lag < limiar" / "partições atribuídas > 0"), no grupo `readiness` só se a instância
consome. **Separar os deployments** (consumer vs API) é a arquitetura-alvo: aí cada probe
significa o que diz. Alertar em lag do consumer independente do health check — lag é o sinal
real de "ingestão saudável".

---

## Pontos menores

- **Separar consumer e API em dois deployments** — hoje um processo faz os dois. Em escala:
  consumer escala por lag (sem LB), API escala por RPS (com LB); deploy ruim de um não trava
  o outro. É a evolução de maior impacto sob N instâncias.
- **Kafka sem key por `account.id`** — assumimos e documentamos essa premissa; se o
  autorizador não fizer, a corretude segue (escrita condicional), mas cai a eficiência
  (mais no-op — ver item 6) e a ordem por partição deixa de significar ordem por conta.
- **`transaction.currency`** — validado só sinteticamente (`^[A-Z]{3}$`), sem lista ISO 4217
  completa e sem cross-check com `account.balance.currency` (FX é legítimo — cross-check
  seria errado).
- **`account.created_at`** — presença validada (RN-ING-01) mas nunca usado nem persistido.
- **Custo da DLT** — retenção / política de compactação do tópico `...DLT` não definida.
