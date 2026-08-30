package com.ledger.balance.adapter.output.dynamodb

import com.ledger.balance.domain.model.AccountBalance
import com.ledger.balance.domain.model.BalanceUpdateResult
import com.ledger.balance.port.output.AccountBalanceRepository
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest

@Component
class DynamoDbAccountBalanceRepository(
    private val dynamoDbClient: DynamoDbClient,
    @Value("\${account-balances.table-name}") private val tableName: String,
) : AccountBalanceRepository {

    private val logger = LoggerFactory.getLogger(javaClass)

    override fun upsertIfNewer(balance: AccountBalance): BalanceUpdateResult {
        val request =
            PutItemRequest
                .builder()
                .tableName(tableName)
                .item(AccountBalanceItem.toItem(balance))
                .conditionExpression("attribute_not_exists(#pk) OR #ts < :ts")
                .expressionAttributeNames(
                    mapOf(
                        "#pk" to AccountBalanceItem.ACCOUNT_ID,
                        "#ts" to AccountBalanceItem.LAST_TRANSACTION_TIMESTAMP,
                    ),
                ).expressionAttributeValues(
                    mapOf(":ts" to AttributeValue.builder().n(balance.lastTransactionTimestamp.toString()).build()),
                ).build()

        return try {
            dynamoDbClient.putItem(request)
            BalanceUpdateResult.APPLIED
        } catch (_: ConditionalCheckFailedException) {
            logger.debug(
                "Skipped stale/duplicate transaction {} for account {} (event ts {})",
                balance.lastTransactionId,
                balance.accountId,
                balance.lastTransactionTimestamp,
            )
            BalanceUpdateResult.SKIPPED_STALE_OR_DUPLICATE
        }
    }
}
