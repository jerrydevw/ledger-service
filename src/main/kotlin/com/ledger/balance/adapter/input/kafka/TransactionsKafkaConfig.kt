package com.ledger.balance.adapter.input.kafka

import com.ledger.balance.domain.exception.InvalidTransactionEventException
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory
import org.springframework.kafka.core.ConsumerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries
import tools.jackson.core.JacksonException

@Configuration
class TransactionsKafkaConfig(
    @Value("\${transactions.dlt-topic-name}") private val dltTopic: String,
    @Value("\${transactions.retry.initial-interval-ms}") private val retryInitialMs: Long,
    @Value("\${transactions.retry.multiplier}") private val retryMultiplier: Double,
    @Value("\${transactions.retry.max-interval-ms}") private val retryMaxMs: Long,
    @Value("\${transactions.retry.max-retries}") private val retryMaxRetries: Int,
    @Value("\${transactions.listener-concurrency}") private val listenerConcurrency: Int,
) {

    private val logger = LoggerFactory.getLogger(javaClass)

    @Bean
    fun transactionsKafkaListenerContainerFactory(
        configurer: ConcurrentKafkaListenerContainerFactoryConfigurer,
        consumerFactory: ConsumerFactory<Any, Any>,
        kafkaTemplate: KafkaTemplate<Any, Any>,
    ): ConcurrentKafkaListenerContainerFactory<*, *> =
        ConcurrentKafkaListenerContainerFactory<Any, Any>().also { factory ->
            configurer.configure(factory, consumerFactory)
            factory.setConcurrency(listenerConcurrency)
            factory.setCommonErrorHandler(errorHandler(kafkaTemplate))
        }

    private fun errorHandler(kafkaTemplate: KafkaTemplate<Any, Any>): DefaultErrorHandler {
        val recoverer =
            DeadLetterPublishingRecoverer(kafkaTemplate) { record: ConsumerRecord<*, *>, exception ->
                logger.warn(
                    "Routing record to DLT '{}' (source partition {}, offset {}): {}",
                    dltTopic, record.partition(), record.offset(), exception.cause?.message ?: exception.message,
                )
                org.apache.kafka.common.TopicPartition(dltTopic, -1)
            }

        val backOff =
            ExponentialBackOffWithMaxRetries(retryMaxRetries).apply {
                initialInterval = retryInitialMs
                multiplier = retryMultiplier
                maxInterval = retryMaxMs
            }

        return DefaultErrorHandler(recoverer, backOff).apply {
            addNotRetryableExceptions(
                InvalidTransactionEventException::class.java,
                JacksonException::class.java,
            )
            setCommitRecovered(true)
        }
    }
}
