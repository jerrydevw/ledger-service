package com.ledger.balance.application

import com.ledger.balance.domain.exception.InvalidTransactionEventException
import com.ledger.balance.domain.model.AccountBalance
import com.ledger.balance.domain.model.BalanceUpdateCommand
import com.ledger.balance.domain.model.BalanceUpdateResult
import com.ledger.balance.domain.model.Money
import com.ledger.balance.port.output.AccountBalanceRepository
import java.math.BigDecimal
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class UpdateBalanceFromTransactionServiceTest {

    private class FakeRepository : AccountBalanceRepository {
        val store = mutableMapOf<UUID, AccountBalance>()

        override fun upsertIfNewer(balance: AccountBalance): BalanceUpdateResult {
            val current = store[balance.accountId]
            return if (current == null || current.lastTransactionTimestamp < balance.lastTransactionTimestamp) {
                store[balance.accountId] = balance
                BalanceUpdateResult.APPLIED
            } else {
                BalanceUpdateResult.SKIPPED_STALE_OR_DUPLICATE
            }
        }
    }

    private val accountId = UUID.fromString("5b19c8b6-0cc4-4c72-a989-0c2ee15fa975")
    private val ownerId = UUID.fromString("315e3cfe-f4af-4cd2-b298-a449e614349a")
    private val clock = Clock.fixed(Instant.parse("2026-08-29T10:15:30Z"), ZoneOffset.UTC)
    private val repository = FakeRepository()
    private val service = UpdateBalanceFromTransactionService(repository, "America/Sao_Paulo", clock)

    private fun command(
        timestamp: Long,
        amount: String = "100.00",
        status: String = "APPROVED",
        type: String = "CREDIT",
    ) = BalanceUpdateCommand(
        accountId = accountId,
        ownerId = ownerId,
        balance = Money(BigDecimal(amount), "BRL"),
        accountStatus = "ENABLED",
        transactionId = UUID.randomUUID(),
        transactionType = type,
        transactionStatus = status,
        transactionTimestamp = timestamp,
    )

    @Test
    fun `applies a first-seen event and stores the snapshot`() {
        val result = service.apply(command(timestamp = 1_000, amount = "183.12"))

        assertEquals(BalanceUpdateResult.APPLIED, result)
        val stored = repository.store.getValue(accountId)
        assertEquals(BigDecimal("183.12"), stored.balance.amount)
        assertEquals(1_000, stored.lastTransactionTimestamp)
        assertEquals("2026-08-29T10:15:30Z", stored.ingestedAt.toString())
    }

    @Test
    fun `skips an out-of-order (older) event without touching the stored snapshot`() {
        service.apply(command(timestamp = 2_000, amount = "500.00"))

        val result = service.apply(command(timestamp = 1_000, amount = "1.00"))

        assertEquals(BalanceUpdateResult.SKIPPED_STALE_OR_DUPLICATE, result)
        assertEquals(BigDecimal("500.00"), repository.store.getValue(accountId).balance.amount)
    }

    @Test
    fun `skips a duplicate delivery of the same timestamp`() {
        service.apply(command(timestamp = 2_000, amount = "500.00"))

        val result = service.apply(command(timestamp = 2_000, amount = "500.00"))

        assertEquals(BalanceUpdateResult.SKIPPED_STALE_OR_DUPLICATE, result)
    }

    @Test
    fun `converges to the newest snapshot regardless of arrival order`() {
        val results = listOf(3_000L, 1_000L, 5_000L, 2_000L, 4_000L)
            .map { ts -> service.apply(command(timestamp = ts, amount = "$ts.00")) }

        assertEquals(
            listOf(
                BalanceUpdateResult.APPLIED,
                BalanceUpdateResult.SKIPPED_STALE_OR_DUPLICATE,
                BalanceUpdateResult.APPLIED,
                BalanceUpdateResult.SKIPPED_STALE_OR_DUPLICATE,
                BalanceUpdateResult.SKIPPED_STALE_OR_DUPLICATE,
            ),
            results,
        )
        assertEquals(5_000, repository.store.getValue(accountId).lastTransactionTimestamp)
        assertEquals(BigDecimal("5000.00"), repository.store.getValue(accountId).balance.amount)
    }

    @Test
    fun `applies every transaction status as long as the timestamp advances (RN-ING-04)`() {
        assertEquals(BalanceUpdateResult.APPLIED, service.apply(command(timestamp = 1_000, status = "APPROVED")))
        assertEquals(BalanceUpdateResult.APPLIED, service.apply(command(timestamp = 2_000, status = "DECLINED")))
        assertEquals(BalanceUpdateResult.APPLIED, service.apply(command(timestamp = 3_000, status = "REJECTED")))
        assertEquals(3_000, repository.store.getValue(accountId).lastTransactionTimestamp)
    }

    @Test
    fun `rejects an event whose timestamp is not a positive epoch-micros value`() {
        assertFailsWith<InvalidTransactionEventException> { service.apply(command(timestamp = 0)) }
    }
}
