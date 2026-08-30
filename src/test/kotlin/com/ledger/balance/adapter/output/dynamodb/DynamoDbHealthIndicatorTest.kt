package com.ledger.balance.adapter.output.dynamodb

import org.junit.jupiter.api.Test
import org.mockito.BDDMockito.given
import org.mockito.Mockito.any
import org.mockito.Mockito.mock
import org.springframework.boot.health.contributor.Status
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse
import kotlin.test.assertEquals

class DynamoDbHealthIndicatorTest {

    private fun indicatorWith(client: DynamoDbClient) = DynamoDbHealthIndicator(client, "AccountBalances")

    @Test
    fun `reports UP with the table detail when the sentinel GetItem round-trips`() {
        val client = mock(DynamoDbClient::class.java)
        given(client.getItem(any(GetItemRequest::class.java))).willReturn(GetItemResponse.builder().build())

        val health = indicatorWith(client).health()

        assertEquals(Status.UP, health.status)
        assertEquals("AccountBalances", health.details["table"])
    }

    @Test
    fun `reports DOWN when GetItem fails`() {
        val client = mock(DynamoDbClient::class.java)
        given(client.getItem(any(GetItemRequest::class.java))).willThrow(RuntimeException("dynamo down"))

        assertEquals(Status.DOWN, indicatorWith(client).health().status)
    }
}
