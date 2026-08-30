package com.ledger.balance.adapter.output.dynamodb

import io.github.resilience4j.circuitbreaker.CircuitBreaker
import org.junit.jupiter.api.Test
import org.mockito.ArgumentCaptor
import org.mockito.BDDMockito.given
import org.mockito.Mockito.any
import org.mockito.Mockito.mock
import org.mockito.Mockito.verify
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse
import java.math.BigDecimal
import java.time.Instant
import java.time.OffsetDateTime
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.test.assertFailsWith

class DynamoDbAccountBalanceProviderTest {

    private val accountId = UUID.fromString("5b19c8b6-0cc4-4c72-a989-0c2ee15fa975")

    private fun s(value: String) = AttributeValue.builder().s(value).build()
    private fun n(value: String) = AttributeValue.builder().n(value).build()

    private val storedItem = mapOf(
        "accountId" to s("5b19c8b6-0cc4-4c72-a989-0c2ee15fa975"),
        "ownerId" to s("315e3cfe-f4af-4cd2-b298-a449e614349a"),
        "balanceAmount" to s("183.12"),
        "balanceCurrency" to s("BRL"),
        "accountStatus" to s("ENABLED"),
        "lastTransactionId" to s("8e8ae808-b154-48b5-9f3e-553935cc4543"),
        "lastTransactionTimestamp" to n("1751641364589998"),
        "updatedAt" to s("2025-07-04T12:02:44.589-03:00"),
        "ingestedAt" to s("2026-08-29T10:15:30Z"),
    )

    @Test
    fun `gets the item by partition key and maps it back to the domain model`() {
        val client = mock(DynamoDbClient::class.java)
        given(client.getItem(any(GetItemRequest::class.java)))
            .willReturn(GetItemResponse.builder().item(storedItem).build())
        val provider = DynamoDbAccountBalanceProvider(client, CircuitBreaker.ofDefaults("test"), "AccountBalances")

        val balance = provider.findByAccountId(accountId)!!

        assertEquals(accountId, balance.accountId)
        assertEquals(UUID.fromString("315e3cfe-f4af-4cd2-b298-a449e614349a"), balance.ownerId)
        assertEquals(BigDecimal("183.12"), balance.balance.amount)
        assertEquals("BRL", balance.balance.currency)
        assertEquals("ENABLED", balance.accountStatus)
        assertEquals(1_751_641_364_589_998, balance.lastTransactionTimestamp)
        assertEquals(OffsetDateTime.parse("2025-07-04T12:02:44.589-03:00"), balance.updatedAt)
        assertEquals(Instant.parse("2026-08-29T10:15:30Z"), balance.ingestedAt)

        val captor = ArgumentCaptor.forClass(GetItemRequest::class.java)
        verify(client).getItem(captor.capture())
        assertEquals("AccountBalances", captor.value.tableName())
        assertEquals("5b19c8b6-0cc4-4c72-a989-0c2ee15fa975", captor.value.key()["accountId"]?.s())
    }

    @Test
    fun `surfaces a wrapped IllegalStateException when the stored item is missing an attribute`() {
        val client = mock(DynamoDbClient::class.java)
        given(client.getItem(any(GetItemRequest::class.java)))
            .willReturn(GetItemResponse.builder().item(storedItem.minus("balanceCurrency")).build())
        val provider = DynamoDbAccountBalanceProvider(client, CircuitBreaker.ofDefaults("test"), "AccountBalances")

        val e = assertFailsWith<IllegalStateException> { provider.findByAccountId(accountId) }
        assertTrue(e.message!!.contains("corrupt AccountBalances item for accountId=5b19c8b6-0cc4-4c72-a989-0c2ee15fa975"))
    }

    @Test
    fun `returns null when the account has no stored snapshot`() {
        val client = mock(DynamoDbClient::class.java)
        given(client.getItem(any(GetItemRequest::class.java)))
            .willReturn(GetItemResponse.builder().build())
        val provider = DynamoDbAccountBalanceProvider(client, CircuitBreaker.ofDefaults("test"), "AccountBalances")

        assertNull(provider.findByAccountId(accountId))
    }
}
