package com.ledger.balance.adapter.output.dynamodb

import com.ledger.balance.domain.model.AccountBalance
import com.ledger.balance.domain.model.BalanceUpdateResult
import com.ledger.balance.domain.model.Money
import org.junit.jupiter.api.Test
import org.mockito.ArgumentCaptor
import org.mockito.BDDMockito.given
import org.mockito.Mockito.any
import org.mockito.Mockito.mock
import org.mockito.Mockito.verify
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughputExceededException
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse
import java.math.BigDecimal
import java.time.Instant
import java.time.OffsetDateTime
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class DynamoDbAccountBalanceRepositoryTest {

    private val snapshot = AccountBalance(
        accountId = UUID.fromString("5b19c8b6-0cc4-4c72-a989-0c2ee15fa975"),
        ownerId = UUID.fromString("315e3cfe-f4af-4cd2-b298-a449e614349a"),
        balance = Money(BigDecimal("183.12"), "BRL"),
        accountStatus = "ENABLED",
        lastTransactionId = UUID.fromString("8e8ae808-b154-48b5-9f3e-553935cc4543"),
        lastTransactionTimestamp = 1_751_641_364_589_998,
        updatedAt = OffsetDateTime.parse("2025-07-04T12:02:44.589998-03:00"),
        ingestedAt = Instant.parse("2026-08-29T10:15:30Z"),
    )

    @Test
    fun `writes a conditional PutItem to the configured table and reports APPLIED`() {
        val client = mock(DynamoDbClient::class.java)
        given(client.putItem(any(PutItemRequest::class.java))).willReturn(PutItemResponse.builder().build())
        val repository = DynamoDbAccountBalanceRepository(client, "AccountBalances")

        val result = repository.upsertIfNewer(snapshot)

        assertEquals(BalanceUpdateResult.APPLIED, result)

        val captor = ArgumentCaptor.forClass(PutItemRequest::class.java)
        verify(client).putItem(captor.capture())
        val request = captor.value

        assertEquals("AccountBalances", request.tableName())
        assertEquals("attribute_not_exists(#pk) OR #ts < :ts", request.conditionExpression())
        assertEquals("accountId", request.expressionAttributeNames()["#pk"])
        assertEquals("lastTransactionTimestamp", request.expressionAttributeNames()["#ts"])
        assertEquals("1751641364589998", request.expressionAttributeValues()[":ts"]?.n())

        assertEquals("5b19c8b6-0cc4-4c72-a989-0c2ee15fa975", request.item()["accountId"]?.s())
        assertEquals("315e3cfe-f4af-4cd2-b298-a449e614349a", request.item()["ownerId"]?.s())
        assertEquals("183.12", request.item()["balanceAmount"]?.s())
        assertEquals("BRL", request.item()["balanceCurrency"]?.s())
        assertEquals("ENABLED", request.item()["accountStatus"]?.s())
        assertEquals("8e8ae808-b154-48b5-9f3e-553935cc4543", request.item()["lastTransactionId"]?.s())
        assertEquals("1751641364589998", request.item()["lastTransactionTimestamp"]?.n())
        assertEquals("2025-07-04T12:02:44.589-03:00", request.item()["updatedAt"]?.s())
        assertEquals("2026-08-29T10:15:30Z", request.item()["ingestedAt"]?.s())
    }

    @Test
    fun `maps a rejected condition to SKIPPED_STALE_OR_DUPLICATE without throwing`() {
        val client = mock(DynamoDbClient::class.java)
        given(client.putItem(any(PutItemRequest::class.java)))
            .willThrow(ConditionalCheckFailedException.builder().message("stale").build())
        val repository = DynamoDbAccountBalanceRepository(client, "AccountBalances")

        assertEquals(BalanceUpdateResult.SKIPPED_STALE_OR_DUPLICATE, repository.upsertIfNewer(snapshot))
    }

    @Test
    fun `propagates a transient DynamoDB failure so the Kafka error handler can retry or DLT it`() {
        val client = mock(DynamoDbClient::class.java)
        given(client.putItem(any(PutItemRequest::class.java)))
            .willThrow(ProvisionedThroughputExceededException.builder().message("throttled").build())
        val repository = DynamoDbAccountBalanceRepository(client, "AccountBalances")

        assertFailsWith<ProvisionedThroughputExceededException> { repository.upsertIfNewer(snapshot) }
    }
}
