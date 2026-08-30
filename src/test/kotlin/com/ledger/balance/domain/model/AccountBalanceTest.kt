package com.ledger.balance.domain.model

import com.ledger.balance.domain.exception.InvalidTransactionEventException
import java.math.BigDecimal
import java.time.Instant
import java.time.ZoneId
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class AccountBalanceTest {

    private val zone = ZoneId.of("America/Sao_Paulo")
    private val ingestedAt = Instant.parse("2026-08-29T10:15:30Z")

    private fun command(
        timestamp: Long = 1_751_641_364_589_998,
        currency: String = "BRL",
    ) = BalanceUpdateCommand(
        accountId = UUID.fromString("5b19c8b6-0cc4-4c72-a989-0c2ee15fa975"),
        ownerId = UUID.fromString("315e3cfe-f4af-4cd2-b298-a449e614349a"),
        balance = Money(BigDecimal("183.12"), currency),
        accountStatus = "ENABLED",
        transactionId = UUID.fromString("8e8ae808-b154-48b5-9f3e-553935cc4543"),
        transactionType = "CREDIT",
        transactionStatus = "APPROVED",
        transactionTimestamp = timestamp,
    )

    @Test
    fun `builds a snapshot deriving updatedAt from the event timestamp in the configured zone`() {
        val snapshot = AccountBalance.fromCommand(command(), zone, ingestedAt)

        assertEquals(UUID.fromString("5b19c8b6-0cc4-4c72-a989-0c2ee15fa975"), snapshot.accountId)
        assertEquals(UUID.fromString("315e3cfe-f4af-4cd2-b298-a449e614349a"), snapshot.ownerId)
        assertEquals(BigDecimal("183.12"), snapshot.balance.amount)
        assertEquals("BRL", snapshot.balance.currency)
        assertEquals(1_751_641_364_589_998, snapshot.lastTransactionTimestamp)
        assertEquals("2025-07-04T12:02:44.589-03:00", snapshot.updatedAt.toString())
        assertEquals(ingestedAt, snapshot.ingestedAt)
    }

    @Test
    fun `rejects a non-positive event timestamp`() {
        assertFailsWith<InvalidTransactionEventException> {
            AccountBalance.fromCommand(command(timestamp = 0), zone, ingestedAt)
        }
    }

    @Test
    fun `rejects an invalid currency`() {
        assertFailsWith<InvalidTransactionEventException> {
            AccountBalance.fromCommand(command(currency = "brl"), zone, ingestedAt)
        }
    }
}
