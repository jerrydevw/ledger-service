package com.ledger.balance.domain.model

import com.ledger.balance.domain.exception.InvalidTransactionEventException
import java.math.BigDecimal
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class MoneyTest {

    @Test
    fun `accepts a valid ISO 4217 currency code`() {
        val money = Money(BigDecimal("183.12"), "BRL")

        assertEquals(BigDecimal("183.12"), money.amount)
        assertEquals("BRL", money.currency)
    }

    @Test
    fun `preserves the scale that arrived in the event`() {
        assertEquals("183.12", Money(BigDecimal("183.12"), "BRL").amount.toPlainString())
        assertEquals("100.00", Money(BigDecimal("100.00"), "BRL").amount.toPlainString())
        assertEquals("0.01", Money(BigDecimal("0.01"), "USD").amount.toPlainString())
    }

    @Test
    fun `keeps full precision for a negative (overdraft) balance`() {
        assertEquals(BigDecimal("-12.34"), Money(BigDecimal("-12.34"), "BRL").amount)
    }

    @Test
    fun `rejects a lowercase or malformed currency code`() {
        assertFailsWith<InvalidTransactionEventException> { Money(BigDecimal.ONE, "brl") }
        assertFailsWith<InvalidTransactionEventException> { Money(BigDecimal.ONE, "REAL") }
        assertFailsWith<InvalidTransactionEventException> { Money(BigDecimal.ONE, "") }
        assertFailsWith<InvalidTransactionEventException> { Money(BigDecimal.ONE, "12") }
    }
}
