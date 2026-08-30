package com.ledger.balance.domain.model

import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneId
import java.time.temporal.ChronoUnit
import java.util.UUID

data class AccountBalance(
    val accountId: UUID,
    val ownerId: UUID,
    val balance: Money,
    val accountStatus: String,
    val lastTransactionId: UUID,
    val lastTransactionTimestamp: Long,
    val updatedAt: OffsetDateTime,
    val ingestedAt: Instant,
) {
    companion object {
        fun fromCommand(
            command: BalanceUpdateCommand,
            zone: ZoneId,
            ingestedAt: Instant,
        ): AccountBalance =
            AccountBalance(
                accountId = command.accountId,
                ownerId = command.ownerId,
                balance = command.balance,
                accountStatus = command.accountStatus,
                lastTransactionId = command.transactionId,
                lastTransactionTimestamp = command.transactionTimestamp,
                updatedAt = EventTimestamp.toOffsetDateTime(command.transactionTimestamp, zone).truncatedTo(ChronoUnit.MILLIS),
                ingestedAt = ingestedAt,
            )
    }
}
