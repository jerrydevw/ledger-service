package com.ledger.balance.adapter.input.kafka

import com.ledger.balance.domain.exception.InvalidTransactionEventException
import com.ledger.balance.adapter.input.kafka.dto.TransactionEventMessage
import tools.jackson.databind.json.JsonMapper
import java.math.BigDecimal
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class TransactionEventMapperTest {

    private val mapper = JsonMapper.builder().build()

    private val canonicalPayload = """
        {
          "transaction": {
            "id": "8e8ae808-b154-48b5-9f3e-553935cc4543",
            "type": "CREDIT",
            "amount": 97.07,
            "currency": "BRL",
            "status": "APPROVED",
            "timestamp": 1751641364589998
          },
          "account": {
            "id": "5b19c8b6-0cc4-4c72-a989-0c2ee15fa975",
            "owner": "315e3cfe-f4af-4cd2-b298-a449e614349a",
            "created_at": 1634874339000000,
            "status": "ENABLED",
            "balance": { "amount": 183.12, "currency": "BRL" }
          }
        }
    """.trimIndent()

    private fun parse(json: String) = mapper.readValue(json, TransactionEventMessage::class.java)

    @Test
    fun `maps the canonical payload preserving decimal precision`() {
        val command = TransactionEventMapper.toCommand(parse(canonicalPayload))

        assertEquals(UUID.fromString("5b19c8b6-0cc4-4c72-a989-0c2ee15fa975"), command.accountId)
        assertEquals(UUID.fromString("315e3cfe-f4af-4cd2-b298-a449e614349a"), command.ownerId)
        assertEquals(UUID.fromString("8e8ae808-b154-48b5-9f3e-553935cc4543"), command.transactionId)
        assertEquals(BigDecimal("183.12"), command.balance.amount)
        assertEquals("BRL", command.balance.currency)
        assertEquals("ENABLED", command.accountStatus)
        assertEquals("CREDIT", command.transactionType)
        assertEquals("APPROVED", command.transactionStatus)
        assertEquals(1_751_641_364_589_998, command.transactionTimestamp)
    }

    @Test
    fun `rejects a message missing the transaction block`() {
        val json = """{"account":{"id":"5b19c8b6-0cc4-4c72-a989-0c2ee15fa975"}}"""
        val e = assertFailsWith<InvalidTransactionEventException> { TransactionEventMapper.toCommand(parse(json)) }
        assertEquals("missing mandatory field 'transaction'", e.message)
    }

    @Test
    fun `rejects a message missing a nested mandatory field`() {
        val json = """
            {
              "transaction": { "id": "8e8ae808-b154-48b5-9f3e-553935cc4543", "type": "CREDIT",
                "amount": 97.07, "status": "APPROVED", "timestamp": 1751641364589998 },
              "account": { "id": "5b19c8b6-0cc4-4c72-a989-0c2ee15fa975",
                "owner": "315e3cfe-f4af-4cd2-b298-a449e614349a", "created_at": 1634874339000000,
                "status": "ENABLED", "balance": { "amount": 183.12, "currency": "BRL" } }
            }
        """.trimIndent()

        val e = assertFailsWith<InvalidTransactionEventException> { TransactionEventMapper.toCommand(parse(json)) }
        assertEquals("missing mandatory field 'transaction.currency'", e.message)
    }

    @Test
    fun `rejects a non-UUID account id`() {
        val json = canonicalPayload.replace("5b19c8b6-0cc4-4c72-a989-0c2ee15fa975", "not-a-uuid")
        val e = assertFailsWith<InvalidTransactionEventException> { TransactionEventMapper.toCommand(parse(json)) }
        assertEquals(true, e.message!!.contains("account.id"))
    }

    @Test
    fun `rejects a blank mandatory string`() {
        val json = canonicalPayload.replace("\"status\": \"APPROVED\"", "\"status\": \"\"")
        assertFailsWith<InvalidTransactionEventException> { TransactionEventMapper.toCommand(parse(json)) }
    }

    @Test
    fun `reports the missing mandatory field for each nulled key`() {
        val cases = listOf(
            "\"id\": \"8e8ae808-b154-48b5-9f3e-553935cc4543\"" to "transaction.id",
            "\"type\": \"CREDIT\"" to "transaction.type",
            "\"amount\": 97.07" to "transaction.amount",
            "\"status\": \"APPROVED\"" to "transaction.status",
            "\"timestamp\": 1751641364589998" to "transaction.timestamp",
            "\"owner\": \"315e3cfe-f4af-4cd2-b298-a449e614349a\"" to "account.owner",
            "\"created_at\": 1634874339000000" to "account.created_at",
            "\"status\": \"ENABLED\"" to "account.status",
        )
        cases.forEach { (fragment, expectedField) ->
            val key = fragment.substringBefore(":")
            val json = canonicalPayload.replace(fragment, "$key: null")
            val e = assertFailsWith<InvalidTransactionEventException>("nulling $fragment") {
                TransactionEventMapper.toCommand(parse(json))
            }
            assertEquals("missing mandatory field '$expectedField'", e.message, "for $expectedField")
        }
    }

    @Test
    fun `rejects a non-UUID transaction id`() {
        val json = canonicalPayload.replace("8e8ae808-b154-48b5-9f3e-553935cc4543", "1234")
        val e = assertFailsWith<InvalidTransactionEventException> { TransactionEventMapper.toCommand(parse(json)) }
        assertEquals(true, e.message!!.contains("transaction.id"))
    }

    @Test
    fun `rejects a message missing the account balance block`() {
        val json = canonicalPayload.replace("\"balance\": { \"amount\": 183.12, \"currency\": \"BRL\" }", "\"other\": 1")
        val e = assertFailsWith<InvalidTransactionEventException> { TransactionEventMapper.toCommand(parse(json)) }
        assertEquals("missing mandatory field 'account.balance'", e.message)
    }

    @Test
    fun `rejects an invalid currency via the Money invariant`() {
        val json = canonicalPayload.replace("\"amount\": 183.12, \"currency\": \"BRL\"", "\"amount\": 183.12, \"currency\": \"brl\"")
        assertFailsWith<InvalidTransactionEventException> { TransactionEventMapper.toCommand(parse(json)) }
    }

    @Test
    fun `rejects a lowercase transaction currency`() {
        val json = canonicalPayload.replace("\"currency\": \"BRL\",", "\"currency\": \"brl\",")
        val e = assertFailsWith<InvalidTransactionEventException> { TransactionEventMapper.toCommand(parse(json)) }
        assertEquals(true, e.message!!.contains("transaction.currency"))
    }

    @Test
    fun `rejects a non-positive transaction timestamp`() {
        listOf("0", "-1").forEach { value ->
            val json = canonicalPayload.replace("\"timestamp\": 1751641364589998", "\"timestamp\": $value")
            val e = assertFailsWith<InvalidTransactionEventException>("timestamp $value") {
                TransactionEventMapper.toCommand(parse(json))
            }
            assertEquals("transaction.timestamp must be a positive epoch-micros value", e.message)
        }
    }
}
