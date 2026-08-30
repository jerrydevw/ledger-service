package com.ledger.balance.adapter.input.web

import com.ledger.balance.adapter.input.web.dto.BalanceResponse
import com.ledger.balance.port.input.GetAccountBalanceUseCase
import org.springframework.http.MediaType
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.RestController
import java.util.UUID

@RestController
class BalanceController(
    private val getAccountBalanceUseCase: GetAccountBalanceUseCase,
) {

    @GetMapping("/balances/{accountId}", produces = [MediaType.APPLICATION_JSON_VALUE])
    fun balance(@PathVariable accountId: UUID): BalanceResponse =
        BalanceResponse.from(getAccountBalanceUseCase.byAccountId(accountId))
}
