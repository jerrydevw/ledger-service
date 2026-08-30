package com.ledger.balance.adapter.input.kafka

import com.ledger.balance.domain.exception.InvalidTransactionEventException
import com.ledger.balance.domain.model.BalanceUpdateCommand
import com.ledger.balance.domain.model.BalanceUpdateResult
import com.ledger.balance.port.input.UpdateBalanceFromTransactionUseCase
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import tools.jackson.databind.json.JsonMapper
import java.math.BigDecimal
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class TransactionEventConsumerTest {

    private val objectMapper = JsonMapper.builder().build()
    private val meterRegistry = SimpleMeterRegistry()

    private val payload = """
        {"transaction":{"id":"8e8ae808-b154-48b5-9f3e-553935cc4543","type":"CREDIT","amount":97.07,
        "currency":"BRL","status":"APPROVED","timestamp":1751641364589998},
        "account":{"id":"5b19c8b6-0cc4-4c72-a989-0c2ee15fa975","owner":"315e3cfe-f4af-4cd2-b298-a449e614349a",
        "created_at":1634874339000000,"status":"ENABLED","balance":{"amount":183.12,"currency":"BRL"}}}
    """.trimIndent().replace("\n", "")

    @Test
    fun `parses the payload and delegates the mapped command to the use case`() {
        val received = mutableListOf<BalanceUpdateCommand>()
        val useCase = UpdateBalanceFromTransactionUseCase { received.add(it); BalanceUpdateResult.APPLIED }
        val consumer = TransactionEventConsumer(useCase, objectMapper, meterRegistry)

        consumer.consume(payload, partition = 2, offset = 42)

        assertEquals(1, received.size)
        assertEquals(BigDecimal("183.12"), received.single().balance.amount)
        assertEquals(1_751_641_364_589_998, received.single().transactionTimestamp)
        assertEquals(
            1.0,
            meterRegistry.counter("transactions_consumed_total", "status", "APPROVED", "outcome", "applied").count(),
        )
    }

    @Test
    fun `tolerates missing partition and offset headers`() {
        val received = mutableListOf<BalanceUpdateCommand>()
        val useCase = UpdateBalanceFromTransactionUseCase { received.add(it); BalanceUpdateResult.APPLIED }
        val consumer = TransactionEventConsumer(useCase, objectMapper, meterRegistry)

        consumer.consume(payload, partition = null, offset = null)

        assertEquals(1, received.size)
    }

    @Test
    fun `counts a stale or duplicate delivery as ignored, not an error`() {
        val useCase = UpdateBalanceFromTransactionUseCase { BalanceUpdateResult.SKIPPED_STALE_OR_DUPLICATE }
        val consumer = TransactionEventConsumer(useCase, objectMapper, meterRegistry)

        consumer.consume(payload, partition = 0, offset = 1)

        assertEquals(
            1.0,
            meterRegistry.counter("transactions_consumed_total", "status", "APPROVED", "outcome", "ignored").count(),
        )
    }

    @Test
    fun `propagates a schema violation and counts it as rejected`() {
        val useCase = UpdateBalanceFromTransactionUseCase { BalanceUpdateResult.APPLIED }
        val consumer = TransactionEventConsumer(useCase, objectMapper, meterRegistry)

        assertFailsWith<InvalidTransactionEventException> {
            consumer.consume("""{"account":{"id":"5b19c8b6-0cc4-4c72-a989-0c2ee15fa975"}}""", partition = 0, offset = 2)
        }
        assertEquals(
            1.0,
            meterRegistry.counter("transactions_consumed_total", "outcome", "rejected", "reason", "schema").count(),
        )
    }

    @Test
    fun `propagates malformed JSON and counts it as rejected`() {
        val useCase = UpdateBalanceFromTransactionUseCase { BalanceUpdateResult.APPLIED }
        val consumer = TransactionEventConsumer(useCase, objectMapper, meterRegistry)

        assertFailsWith<Exception> { consumer.consume("{ not json", partition = 0, offset = 3) }
        assertEquals(
            1.0,
            meterRegistry.counter("transactions_consumed_total", "outcome", "rejected", "reason", "json").count(),
        )
    }
}
