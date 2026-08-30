package com.ledger.balance.domain.model

import java.util.UUID

data class BalanceUpdateCommand(
    val accountId: UUID,
    val ownerId: UUID,
    val balance: Money,
    val accountStatus: String,
    val transactionId: UUID,
    val transactionType: String,
    val transactionStatus: String,
    val transactionTimestamp: Long,
)
