package com.ledger.balance.adapter.output.dynamodb

import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.health.contributor.AbstractHealthIndicator
import org.springframework.boot.health.contributor.Health
import org.springframework.stereotype.Component
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest

@Component("accountBalancesDynamoDb")
class DynamoDbHealthIndicator(
    private val dynamoDbClient: DynamoDbClient,
    @Value("\${account-balances.table-name}") private val tableName: String,
) : AbstractHealthIndicator() {

    override fun doHealthCheck(builder: Health.Builder) {
        dynamoDbClient.getItem(
            GetItemRequest.builder()
                .tableName(tableName)
                .key(mapOf(AccountBalanceItem.ACCOUNT_ID to AttributeValue.builder().s(HEALTH_SENTINEL_KEY).build()))
                .build(),
        )
        builder
            .up()
            .withDetail("table", tableName)
    }

    private companion object {
        const val HEALTH_SENTINEL_KEY = "__health__"
    }
}
