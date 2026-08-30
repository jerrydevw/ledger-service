package com.ledger.balance.adapter.output.dynamodb

import com.ledger.balance.domain.model.AccountBalance
import com.ledger.balance.domain.model.Money
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import java.math.BigDecimal
import java.time.Instant
import java.time.OffsetDateTime
import java.time.format.DateTimeFormatter
import java.util.UUID

internal object AccountBalanceItem {

    private val UPDATED_AT_FORMATTER: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSXXX")

    const val ACCOUNT_ID = "accountId"
    const val OWNER_ID = "ownerId"
    const val BALANCE_AMOUNT = "balanceAmount"
    const val BALANCE_CURRENCY = "balanceCurrency"
    const val ACCOUNT_STATUS = "accountStatus"
    const val LAST_TRANSACTION_ID = "lastTransactionId"
    const val LAST_TRANSACTION_TIMESTAMP = "lastTransactionTimestamp"
    const val UPDATED_AT = "updatedAt"
    const val INGESTED_AT = "ingestedAt"

    fun toItem(balance: AccountBalance): Map<String, AttributeValue> =
        mapOf(
            ACCOUNT_ID to s(balance.accountId.toString()),
            OWNER_ID to s(balance.ownerId.toString()),
            BALANCE_AMOUNT to s(balance.balance.amount.toPlainString()),
            BALANCE_CURRENCY to s(balance.balance.currency),
            ACCOUNT_STATUS to s(balance.accountStatus),
            LAST_TRANSACTION_ID to s(balance.lastTransactionId.toString()),
            LAST_TRANSACTION_TIMESTAMP to n(balance.lastTransactionTimestamp.toString()),
            UPDATED_AT to s(balance.updatedAt.format(UPDATED_AT_FORMATTER)),
            INGESTED_AT to s(balance.ingestedAt.toString()),
        )

    fun fromItem(item: Map<String, AttributeValue>): AccountBalance =
        try {
            AccountBalance(
                accountId = UUID.fromString(item.getValue(ACCOUNT_ID).s()),
                ownerId = UUID.fromString(item.getValue(OWNER_ID).s()),
                balance = Money(BigDecimal(item.getValue(BALANCE_AMOUNT).s()), item.getValue(BALANCE_CURRENCY).s()),
                accountStatus = item.getValue(ACCOUNT_STATUS).s(),
                lastTransactionId = UUID.fromString(item.getValue(LAST_TRANSACTION_ID).s()),
                lastTransactionTimestamp = item.getValue(LAST_TRANSACTION_TIMESTAMP).n().toLong(),
                updatedAt = OffsetDateTime.parse(item.getValue(UPDATED_AT).s()),
                ingestedAt = Instant.parse(item.getValue(INGESTED_AT).s()),
            )
        } catch (e: RuntimeException) {
            val accountId = item[ACCOUNT_ID]?.s() ?: "unknown"
            throw IllegalStateException("corrupt AccountBalances item for accountId=$accountId: ${e.message}", e)
        }

    private fun s(value: String) = AttributeValue.builder().s(value).build()

    private fun n(value: String) = AttributeValue.builder().n(value).build()
}
