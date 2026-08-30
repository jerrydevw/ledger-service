package com.ledger.balance.application

import com.ledger.balance.domain.model.AccountBalance
import com.ledger.balance.domain.model.BalanceUpdateCommand
import com.ledger.balance.domain.model.BalanceUpdateResult
import com.ledger.balance.port.input.UpdateBalanceFromTransactionUseCase
import com.ledger.balance.port.output.AccountBalanceRepository
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import java.time.Clock
import java.time.ZoneId

@Service
class UpdateBalanceFromTransactionService(
    private val accountBalanceRepository: AccountBalanceRepository,
    @Value("\${balance.timestamp-zone}") timestampZone: String,
    private val clock: Clock,
) : UpdateBalanceFromTransactionUseCase {

    private val zone: ZoneId = ZoneId.of(timestampZone)

    override fun apply(command: BalanceUpdateCommand): BalanceUpdateResult {
        val snapshot = AccountBalance.fromCommand(command, zone, clock.instant())
        return accountBalanceRepository.upsertIfNewer(snapshot)
    }
}
