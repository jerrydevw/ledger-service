package com.ledger.balance.adapter.input.kafka

import com.ledger.balance.adapter.input.kafka.dto.TransactionEventMessage
import com.ledger.balance.domain.exception.InvalidTransactionEventException
import com.ledger.balance.domain.model.BalanceUpdateCommand
import com.ledger.balance.domain.model.BalanceUpdateResult
import com.ledger.balance.port.input.UpdateBalanceFromTransactionUseCase
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.slf4j.LoggerFactory
import org.slf4j.MDC
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.support.KafkaHeaders
import org.springframework.messaging.handler.annotation.Header
import org.springframework.messaging.handler.annotation.Payload
import org.springframework.stereotype.Component
import tools.jackson.databind.ObjectMapper

@Component
class TransactionEventConsumer(
    private val updateBalanceFromTransactionUseCase: UpdateBalanceFromTransactionUseCase,
    private val objectMapper: ObjectMapper,
    private val meterRegistry: MeterRegistry,
) {

    private val logger = LoggerFactory.getLogger(javaClass)

    @KafkaListener(
        topics = ["\${transactions.topic-name}"],
        groupId = "\${transactions.consumer-group-id}",
        containerFactory = "transactionsKafkaListenerContainerFactory",
    )
    fun consume(
        @Payload payload: String,
        @Header(KafkaHeaders.RECEIVED_PARTITION, required = false) partition: Int?,
        @Header(KafkaHeaders.OFFSET, required = false) offset: Long?,
    ) {
        val sample = Timer.start(meterRegistry)
        val message = parse(payload)
        val command = map(message)

        val logContext = mapOf(
            "accountId" to command.accountId.toString(),
            "transactionId" to command.transactionId.toString(),
            "kafka.partition" to (partition?.toString() ?: "-"),
            "kafka.offset" to (offset?.toString() ?: "-"),
        )

        withLogContext(logContext) {
            val result = updateBalanceFromTransactionUseCase.apply(command)
            record(command.transactionStatus, result)
            if (result == BalanceUpdateResult.SKIPPED_STALE_OR_DUPLICATE) {
                logger.debug("Ignored stale/duplicate transaction (event ts {})", command.transactionTimestamp)
            }
            sample.stop(meterRegistry.timer("transaction_ingest_seconds"))
        }
    }

    private fun parse(payload: String): TransactionEventMessage =
        try {
            objectMapper.readValue(payload, TransactionEventMessage::class.java)
        } catch (e: Exception) {
            countRejected("json")
            throw e
        }

    private fun map(message: TransactionEventMessage): BalanceUpdateCommand =
        try {
            TransactionEventMapper.toCommand(message)
        } catch (e: InvalidTransactionEventException) {
            countRejected("schema")
            throw e
        }

    private fun countRejected(reason: String) =
        meterRegistry.counter("transactions_consumed_total", "outcome", "rejected", "reason", reason).increment()

    private fun record(status: String, result: BalanceUpdateResult) {
        val outcome = when (result) {
            BalanceUpdateResult.APPLIED -> "applied"
            BalanceUpdateResult.SKIPPED_STALE_OR_DUPLICATE -> "ignored"
        }
        meterRegistry.counter(
            "transactions_consumed_total",
            "status", status,
            "outcome", outcome,
        ).increment()
    }

    private fun <T> withLogContext(context: Map<String, String>, block: () -> T): T {
        context.forEach { (key, value) -> MDC.put(key, value) }
        return try {
            block()
        } finally {
            context.keys.forEach(MDC::remove)
        }
    }
}
