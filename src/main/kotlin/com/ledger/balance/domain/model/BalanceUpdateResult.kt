package com.ledger.balance.domain.model

enum class BalanceUpdateResult {
    APPLIED,

    SKIPPED_STALE_OR_DUPLICATE,
}
