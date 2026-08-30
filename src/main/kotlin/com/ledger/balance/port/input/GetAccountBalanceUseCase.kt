package com.ledger.balance.port.input

import com.ledger.balance.domain.model.AccountBalance
import java.util.UUID

fun interface GetAccountBalanceUseCase {
    fun byAccountId(accountId: UUID): AccountBalance
}
