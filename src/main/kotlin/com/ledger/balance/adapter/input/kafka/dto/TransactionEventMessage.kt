package com.ledger.balance.adapter.input.kafka.dto

import com.fasterxml.jackson.annotation.JsonIgnoreProperties
import com.fasterxml.jackson.annotation.JsonProperty
import java.math.BigDecimal

@JsonIgnoreProperties(ignoreUnknown = true)
data class TransactionEventMessage(
    val transaction: Transaction? = null,
    val account: Account? = null,
) {
    @JsonIgnoreProperties(ignoreUnknown = true)
    data class Transaction(
        val id: String? = null,
        val type: String? = null,
        val amount: BigDecimal? = null,
        val currency: String? = null,
        val status: String? = null,
        val timestamp: Long? = null,
    )

    @JsonIgnoreProperties(ignoreUnknown = true)
    data class Account(
        val id: String? = null,
        val owner: String? = null,
        @JsonProperty("created_at") val createdAt: Long? = null,
        val status: String? = null,
        val balance: Balance? = null,
    )

    @JsonIgnoreProperties(ignoreUnknown = true)
    data class Balance(
        val amount: BigDecimal? = null,
        val currency: String? = null,
    )
}
