package com.ledger.balance.adapter.output.dynamodb

import io.github.resilience4j.circuitbreaker.CircuitBreaker
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry
import io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetrics
import io.micrometer.core.instrument.MeterRegistry
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import java.time.Duration

@Configuration
class DynamoDbResilienceConfig {

    @Bean
    fun circuitBreakerRegistry(meterRegistry: MeterRegistry): CircuitBreakerRegistry {
        val registry = CircuitBreakerRegistry.ofDefaults()
        TaggedCircuitBreakerMetrics.ofCircuitBreakerRegistry(registry).bindTo(meterRegistry)
        return registry
    }

    @Bean("dynamoDbReadCircuitBreaker")
    fun dynamoDbReadCircuitBreaker(circuitBreakerRegistry: CircuitBreakerRegistry): CircuitBreaker {
        val config =
            CircuitBreakerConfig
                .custom()
                .slidingWindowSize(20)
                .failureRateThreshold(50f)
                .slowCallDurationThreshold(Duration.ofSeconds(1))
                .slowCallRateThreshold(50f)
                .waitDurationInOpenState(Duration.ofSeconds(5))
                .permittedNumberOfCallsInHalfOpenState(3)
                .build()
        return circuitBreakerRegistry.circuitBreaker("dynamodb-read", config)
    }
}
