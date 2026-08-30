package com.ledger.balance.adapter.input.kafka

import com.ledger.balance.adapter.input.kafka.dto.TransactionEventMessage
import com.ledger.balance.domain.exception.InvalidTransactionEventException
import com.ledger.balance.domain.model.BalanceUpdateCommand
import com.ledger.balance.domain.model.Money
import java.util.UUID

object TransactionEventMapper {

    private val CURRENCY_CODE = Regex("^[A-Z]{3}$")

    fun toCommand(message: TransactionEventMessage): BalanceUpdateCommand {
        val tx = message.transaction ?: reject("transaction")
        val account = message.account ?: reject("account")
        val balance = account.balance ?: reject("account.balance")

        return BalanceUpdateCommand(
            accountId = uuid(account.id, "account.id"),
            ownerId = uuid(account.owner, "account.owner"),
            balance = Money(
                amount = required(balance.amount, "account.balance.amount"),
                currency = required(balance.currency, "account.balance.currency"),
            ),
            accountStatus = required(account.status, "account.status"),
            transactionId = uuid(tx.id, "transaction.id"),
            transactionType = required(tx.type, "transaction.type"),
            transactionStatus = required(tx.status, "transaction.status"),
            transactionTimestamp = positiveTimestamp(required(tx.timestamp, "transaction.timestamp")),
        ).also {
            required(tx.amount, "transaction.amount")
            currency(required(tx.currency, "transaction.currency"))
            required(account.createdAt, "account.created_at")
        }
    }

    private fun positiveTimestamp(value: Long): Long =
        value.takeIf { it > 0 }
            ?: throw InvalidTransactionEventException("transaction.timestamp must be a positive epoch-micros value")

    private fun currency(value: String): String =
        value.takeIf { CURRENCY_CODE.matches(it) }
            ?: throw InvalidTransactionEventException("transaction.currency '$value' is not a valid ISO 4217 code")

    private fun reject(field: String): Nothing =
        throw InvalidTransactionEventException("missing mandatory field '$field'")

    private fun <T : Any> required(value: T?, field: String): T =
        value ?: reject(field)

    private fun required(value: String?, field: String): String =
        value?.takeIf { it.isNotBlank() } ?: reject(field)

    private fun uuid(value: String?, field: String): UUID =
        try {
            UUID.fromString(required(value, field))
        } catch (_: IllegalArgumentException) {
            throw InvalidTransactionEventException("field '$field' is not a valid UUID: '$value'")
        }
}
