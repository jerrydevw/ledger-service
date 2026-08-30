package com.ledger.balance.application

import com.ledger.balance.domain.exception.AccountNotFoundException
import com.ledger.balance.domain.model.AccountBalance
import com.ledger.balance.port.input.GetAccountBalanceUseCase
import com.ledger.balance.port.output.AccountBalanceProvider
import org.springframework.stereotype.Service
import java.util.UUID

@Service
class GetAccountBalanceService(
    private val accountBalanceProvider: AccountBalanceProvider,
) : GetAccountBalanceUseCase {

    override fun byAccountId(accountId: UUID): AccountBalance =
        accountBalanceProvider.findByAccountId(accountId)
            ?: throw AccountNotFoundException(accountId)
}
