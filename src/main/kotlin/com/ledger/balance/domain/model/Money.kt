package com.ledger.balance.domain.model

import com.ledger.balance.domain.exception.InvalidTransactionEventException
import java.math.BigDecimal

private val ISO_4217_CODE = Regex("^[A-Z]{3}$")

data class Money(
    val amount: BigDecimal,
    val currency: String,
) {
    init {
        if (!ISO_4217_CODE.matches(currency)) {
            throw InvalidTransactionEventException("currency '$currency' is not a valid ISO 4217 code")
        }
    }
}
