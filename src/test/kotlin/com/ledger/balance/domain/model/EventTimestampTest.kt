package com.ledger.balance.domain.model

import com.ledger.balance.domain.exception.InvalidTransactionEventException
import java.time.Instant
import java.time.ZoneId
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class EventTimestampTest {

    private val saoPaulo = ZoneId.of("America/Sao_Paulo")

    @Test
    fun `interprets the epoch value as microseconds, not milliseconds`() {
        val instant = EventTimestamp.toInstant(1_751_641_364_589_998)

        assertEquals(Instant.parse("2025-07-04T15:02:44.589998Z"), instant)
    }

    @Test
    fun `renders an ISO-8601 offset date-time in the configured zone`() {
        val odt = EventTimestamp.toOffsetDateTime(1_751_641_364_589_998, saoPaulo)

        assertEquals("2025-07-04T12:02:44.589998-03:00", odt.toString())
    }

    @Test
    fun `rejects a non-positive timestamp`() {
        assertFailsWith<InvalidTransactionEventException> { EventTimestamp.toInstant(0) }
        assertFailsWith<InvalidTransactionEventException> { EventTimestamp.toInstant(-1) }
    }
}
