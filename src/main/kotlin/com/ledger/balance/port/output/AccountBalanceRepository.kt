package com.ledger.balance.port.output

import com.ledger.balance.domain.model.AccountBalance
import com.ledger.balance.domain.model.BalanceUpdateResult

fun interface AccountBalanceRepository {
    fun upsertIfNewer(balance: AccountBalance): BalanceUpdateResult
}
