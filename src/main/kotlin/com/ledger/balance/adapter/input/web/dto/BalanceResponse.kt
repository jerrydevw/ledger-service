package com.ledger.balance.adapter.input.web.dto

import com.ledger.balance.domain.model.AccountBalance
import com.fasterxml.jackson.annotation.JsonProperty
import java.math.BigDecimal
import java.time.format.DateTimeFormatter
import java.util.UUID

data class BalanceResponse(
    val id: UUID,
    val owner: UUID,
    val balance: Amount,
    @JsonProperty("updated_at") val updatedAt: String,
) {
    data class Amount(val amount: BigDecimal, val currency: String)

    companion object {
        val UPDATED_AT_FORMATTER: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSXXX")

        fun from(balance: AccountBalance): BalanceResponse =
            BalanceResponse(
                id = balance.accountId,
                owner = balance.ownerId,
                balance = Amount(balance.balance.amount, balance.balance.currency),
                updatedAt = balance.updatedAt.format(UPDATED_AT_FORMATTER),
            )
    }
}
