package com.ledger.balance.port.input

import com.ledger.balance.domain.model.BalanceUpdateCommand
import com.ledger.balance.domain.model.BalanceUpdateResult

fun interface UpdateBalanceFromTransactionUseCase {
    fun apply(command: BalanceUpdateCommand): BalanceUpdateResult
}
