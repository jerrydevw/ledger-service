package com.ledger.balance.application

import com.ledger.balance.domain.exception.AccountNotFoundException
import com.ledger.balance.domain.model.AccountBalance
import com.ledger.balance.domain.model.Money
import com.ledger.balance.port.output.AccountBalanceProvider
import java.math.BigDecimal
import java.time.Instant
import java.time.OffsetDateTime
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class GetAccountBalanceServiceTest {

    private val accountId = UUID.fromString("5b19c8b6-0cc4-4c72-a989-0c2ee15fa975")

    private fun snapshot() = AccountBalance(
        accountId = accountId,
        ownerId = UUID.fromString("315e3cfe-f4af-4cd2-b298-a449e614349a"),
        balance = Money(BigDecimal("183.12"), "BRL"),
        accountStatus = "ENABLED",
        lastTransactionId = UUID.randomUUID(),
        lastTransactionTimestamp = 1_751_641_364_589_998,
        updatedAt = OffsetDateTime.parse("2025-07-04T12:02:44.589-03:00"),
        ingestedAt = Instant.parse("2026-08-29T10:15:30Z"),
    )

    @Test
    fun `returns the stored snapshot when the account exists`() {
        val stored = snapshot()
        val service = GetAccountBalanceService(AccountBalanceProvider { if (it == accountId) stored else null })

        assertEquals(stored, service.byAccountId(accountId))
    }

    @Test
    fun `throws AccountNotFoundException when no snapshot exists`() {
        val service = GetAccountBalanceService(AccountBalanceProvider { null })

        val error = assertFailsWith<AccountNotFoundException> { service.byAccountId(accountId) }
        assertEquals(accountId, error.accountId)
    }
}
