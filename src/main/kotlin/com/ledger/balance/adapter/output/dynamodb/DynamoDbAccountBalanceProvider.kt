package com.ledger.balance.adapter.output.dynamodb

import com.ledger.balance.domain.model.AccountBalance
import com.ledger.balance.port.output.AccountBalanceProvider
import io.github.resilience4j.circuitbreaker.CircuitBreaker
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest
import java.util.UUID

@Component
class DynamoDbAccountBalanceProvider(
    private val dynamoDbClient: DynamoDbClient,
    @Qualifier("dynamoDbReadCircuitBreaker") private val circuitBreaker: CircuitBreaker,
    @Value("\${account-balances.table-name}") private val tableName: String,
) : AccountBalanceProvider {

    override fun findByAccountId(accountId: UUID): AccountBalance? =
        circuitBreaker.executeSupplier { getItem(accountId) }

    private fun getItem(accountId: UUID): AccountBalance? {
        val request =
            GetItemRequest
                .builder()
                .tableName(tableName)
                .key(mapOf(AccountBalanceItem.ACCOUNT_ID to AttributeValue.builder().s(accountId.toString()).build()))
                .build()

        val response = dynamoDbClient.getItem(request)
        return if (response.hasItem() && response.item().isNotEmpty()) {
            AccountBalanceItem.fromItem(response.item())
        } else {
            null
        }
    }
}
