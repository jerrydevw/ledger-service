package com.ledger.balance.adapter.output.dynamodb

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import java.time.Duration
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class DynamoDbResilienceConfigTest {

    private val config = DynamoDbResilienceConfig()

    @Test
    fun `builds the read circuit breaker with slow-call detection`() {
        val registry = config.circuitBreakerRegistry(SimpleMeterRegistry())
        val breaker = config.dynamoDbReadCircuitBreaker(registry)

        assertEquals("dynamodb-read", breaker.name)
        assertEquals(Duration.ofSeconds(1), breaker.circuitBreakerConfig.slowCallDurationThreshold)
        assertEquals(50f, breaker.circuitBreakerConfig.slowCallRateThreshold)
        assertEquals(50f, breaker.circuitBreakerConfig.failureRateThreshold)
    }

    @Test
    fun `binds resilience4j circuit breaker metrics to the meter registry`() {
        val meterRegistry = SimpleMeterRegistry()
        val registry = config.circuitBreakerRegistry(meterRegistry)
        config.dynamoDbReadCircuitBreaker(registry)

        val series = meterRegistry.find("resilience4j.circuitbreaker.state").tag("name", "dynamodb-read").meters()
        assertTrue(series.isNotEmpty(), "expected resilience4j_circuitbreaker series for dynamodb-read")
    }
}
