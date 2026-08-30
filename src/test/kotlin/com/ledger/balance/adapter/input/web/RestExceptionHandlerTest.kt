package com.ledger.balance.adapter.input.web

import com.ledger.balance.domain.exception.AccountNotFoundException
import io.github.resilience4j.circuitbreaker.CallNotPermittedException
import io.github.resilience4j.circuitbreaker.CircuitBreaker
import org.springframework.http.HttpStatus
import software.amazon.awssdk.core.exception.SdkClientException
import software.amazon.awssdk.services.dynamodb.model.ResourceNotFoundException
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals

class RestExceptionHandlerTest {

    private val handler = RestExceptionHandler()

    @Test
    fun `unknown account maps to 404`() {
        val problem = handler.handleNotFound(AccountNotFoundException(UUID.fromString("5b19c8b6-0cc4-4c72-a989-0c2ee15fa975")))

        assertEquals(HttpStatus.NOT_FOUND.value(), problem.status)
        assertEquals("Account not found", problem.title)
    }

    @Test
    fun `circuit open maps to 503`() {
        val breaker = CircuitBreaker.ofDefaults("test").apply { transitionToOpenState() }
        val problem = handler.handleDependencyUnavailable(CallNotPermittedException.createCallNotPermittedException(breaker))

        assertEquals(HttpStatus.SERVICE_UNAVAILABLE.value(), problem.status)
    }

    @Test
    fun `sdk failure maps to 503`() {
        val problem = handler.handleDependencyUnavailable(SdkClientException.builder().message("down").build())

        assertEquals(HttpStatus.SERVICE_UNAVAILABLE.value(), problem.status)
    }

    @Test
    fun `anything else maps to 500`() {
        val problem = handler.handleUnexpected(RuntimeException("boom"))

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR.value(), problem.status)
    }

    @Test
    fun `a non-transient SDK failure falls through to 500`() {
        val problem = handler.handleUnexpected(ResourceNotFoundException.builder().message("no such table").build())

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR.value(), problem.status)
    }
}
