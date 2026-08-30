package com.ledger.balance.port.output

import com.ledger.balance.domain.model.AccountBalance
import java.util.UUID

fun interface AccountBalanceProvider {
    fun findByAccountId(accountId: UUID): AccountBalance?
}
