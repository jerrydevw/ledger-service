package com.ledger.balance.adapter.input.kafka.dto

import tools.jackson.databind.json.JsonMapper
import java.math.BigDecimal
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class TransactionEventMessageTest {

    private val mapper = JsonMapper.builder().build()

    @Test
    fun `deserializes the full nested wire shape with created_at aliased`() {
        val json = """
            {"transaction":{"id":"t1","type":"CREDIT","amount":97.07,"currency":"BRL","status":"APPROVED","timestamp":1751641364589998},
             "account":{"id":"a1","owner":"o1","created_at":1634874339000000,"status":"ENABLED","balance":{"amount":183.12,"currency":"BRL"}}}
        """.trimIndent()

        val msg = mapper.readValue(json, TransactionEventMessage::class.java)

        assertEquals("t1", msg.transaction?.id)
        assertEquals(BigDecimal("97.07"), msg.transaction?.amount)
        assertEquals(1_751_641_364_589_998, msg.transaction?.timestamp)
        assertEquals(1_634_874_339_000_000, msg.account?.createdAt)
        assertEquals(BigDecimal("183.12"), msg.account?.balance?.amount)
        assertEquals("BRL", msg.account?.balance?.currency)
    }

    @Test
    fun `tolerates unknown fields and absent blocks`() {
        val msg = mapper.readValue("""{"extra":true}""", TransactionEventMessage::class.java)
        assertNull(msg.transaction)
        assertNull(msg.account)
    }
}
