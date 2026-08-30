package com.ledger.balance.adapter.input.kafka

import com.ledger.balance.port.output.AccountBalanceRepository
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.junit.jupiter.api.Test
import org.mockito.Mockito.timeout
import org.mockito.kotlin.any
import org.mockito.kotlin.never
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.test.context.bean.override.mockito.MockitoBean
import software.amazon.awssdk.core.exception.SdkClientException
import java.time.Duration
import java.util.Properties
import java.util.UUID
import kotlin.test.assertTrue

@SpringBootTest(
    properties = [
        "transactions.retry.initial-interval-ms=200",
        "transactions.retry.multiplier=2.0",
        "transactions.retry.max-interval-ms=800",
        "transactions.retry.max-retries=3",
    ],
)
class TransactionsKafkaErrorHandlingIntegrationTest {

    @Autowired
    private lateinit var kafkaTemplate: KafkaTemplate<String, String>

    @Value("\${transactions.topic-name}")
    private lateinit var topic: String

    @Value("\${transactions.dlt-topic-name}")
    private lateinit var dltTopic: String

    @Value("\${spring.kafka.bootstrap-servers}")
    private lateinit var bootstrapServers: String

    @MockitoBean
    private lateinit var accountBalanceRepository: AccountBalanceRepository

    @Test
    fun `a schema-invalid poison message goes straight to the DLT without reaching the repository`() {
        val accountId = UUID.randomUUID().toString()
        val txId = UUID.randomUUID().toString()
        val poison = """
            {"transaction":{"id":"$txId","type":"CREDIT","amount":97.07,"currency":"BRL","status":"APPROVED"},
            "account":{"id":"$accountId","owner":"315e3cfe-f4af-4cd2-b298-a449e614349a",
            "created_at":1634874339000000,"status":"ENABLED","balance":{"amount":183.12,"currency":"BRL"}}}
        """.trimIndent().replace("\n", "")

        kafkaTemplate.send(topic, accountId, poison)

        assertTrue(awaitDltMessageContaining(txId, Duration.ofSeconds(30)), "poison message should reach the DLT")
        verify(accountBalanceRepository, never()).upsertIfNewer(any())
    }

    @Test
    fun `a transient repository failure is retried and then routed to the DLT`() {
        whenever(accountBalanceRepository.upsertIfNewer(any()))
            .thenThrow(SdkClientException.builder().message("connection reset").build())

        val accountId = UUID.randomUUID().toString()
        val txId = UUID.randomUUID().toString()
        val payload = """
            {"transaction":{"id":"$txId","type":"CREDIT","amount":97.07,"currency":"BRL","status":"APPROVED",
            "timestamp":1751641364589998},"account":{"id":"$accountId",
            "owner":"315e3cfe-f4af-4cd2-b298-a449e614349a","created_at":1634874339000000,"status":"ENABLED",
            "balance":{"amount":183.12,"currency":"BRL"}}}
        """.trimIndent().replace("\n", "")

        kafkaTemplate.send(topic, accountId, payload)

        verify(accountBalanceRepository, timeout(20_000).atLeast(2)).upsertIfNewer(any())
        assertTrue(awaitDltMessageContaining(txId, Duration.ofSeconds(30)), "exhausted message should reach the DLT")
    }

    private fun awaitDltMessageContaining(marker: String, within: Duration): Boolean {
        val props = Properties().apply {
            put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
            put(ConsumerConfig.GROUP_ID_CONFIG, "it-dlt-${UUID.randomUUID()}")
            put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
            put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java)
            put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java)
        }
        KafkaConsumer<String, String>(props).use { consumer ->
            consumer.subscribe(listOf(dltTopic))
            val deadline = System.nanoTime() + within.toNanos()
            while (System.nanoTime() < deadline) {
                val records = consumer.poll(Duration.ofMillis(500))
                if (records.any { it.value().contains(marker) }) return true
            }
        }
        return false
    }
}
