package com.ledger.balance.adapter.input.kafka

import com.ledger.balance.domain.model.AccountBalance
import com.ledger.balance.domain.model.BalanceUpdateResult
import com.ledger.balance.port.output.AccountBalanceRepository
import org.junit.jupiter.api.Test
import org.mockito.Mockito.timeout
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.test.context.bean.override.mockito.MockitoBean
import java.math.BigDecimal
import kotlin.test.assertEquals

@SpringBootTest
class TransactionEventConsumerIntegrationTest {

    @Autowired
    private lateinit var kafkaTemplate: KafkaTemplate<String, String>

    @Value("\${transactions.topic-name}")
    private lateinit var topic: String

    @MockitoBean
    private lateinit var accountBalanceRepository: AccountBalanceRepository

    @Test
    fun `consumes a canonical payload from the real topic and applies the mapped snapshot`() {
        whenever(accountBalanceRepository.upsertIfNewer(any())).thenReturn(BalanceUpdateResult.APPLIED)

        val payload = """
            {"transaction":{"id":"8e8ae808-b154-48b5-9f3e-553935cc4543","type":"CREDIT","amount":97.07,
            "currency":"BRL","status":"APPROVED","timestamp":1751641364589998},
            "account":{"id":"5b19c8b6-0cc4-4c72-a989-0c2ee15fa975","owner":"315e3cfe-f4af-4cd2-b298-a449e614349a",
            "created_at":1634874339000000,"status":"ENABLED","balance":{"amount":183.12,"currency":"BRL"}}}
        """.trimIndent().replace("\n", "")

        kafkaTemplate.send(topic, "5b19c8b6-0cc4-4c72-a989-0c2ee15fa975", payload)

        val captor = argumentCaptor<AccountBalance>()
        verify(accountBalanceRepository, timeout(15_000)).upsertIfNewer(captor.capture())

        val snapshot = captor.firstValue
        assertEquals("5b19c8b6-0cc4-4c72-a989-0c2ee15fa975", snapshot.accountId.toString())
        assertEquals(BigDecimal("183.12"), snapshot.balance.amount)
        assertEquals(1_751_641_364_589_998, snapshot.lastTransactionTimestamp)
        assertEquals("2025-07-04T12:02:44.589-03:00", snapshot.updatedAt.toString())
    }
}
