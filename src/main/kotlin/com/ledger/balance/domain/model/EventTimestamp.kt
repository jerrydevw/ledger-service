package com.ledger.balance.domain.model

import com.ledger.balance.domain.exception.InvalidTransactionEventException
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneId
import java.time.temporal.ChronoUnit

object EventTimestamp {

    fun toInstant(epochMicros: Long): Instant {
        if (epochMicros <= 0) {
            throw InvalidTransactionEventException("transaction timestamp must be a positive epoch-micros value, got $epochMicros")
        }
        return Instant.EPOCH.plus(epochMicros, ChronoUnit.MICROS)
    }

    fun toOffsetDateTime(epochMicros: Long, zone: ZoneId): OffsetDateTime =
        toInstant(epochMicros).atZone(zone).toOffsetDateTime()
}
