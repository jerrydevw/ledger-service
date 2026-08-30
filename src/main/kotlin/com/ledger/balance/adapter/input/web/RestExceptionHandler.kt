package com.ledger.balance.adapter.input.web

import com.ledger.balance.domain.exception.AccountNotFoundException
import io.github.resilience4j.circuitbreaker.CallNotPermittedException
import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.http.ProblemDetail
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.RestControllerAdvice
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException
import software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException
import software.amazon.awssdk.core.exception.ApiCallTimeoutException
import software.amazon.awssdk.core.exception.SdkClientException
import software.amazon.awssdk.services.dynamodb.model.InternalServerErrorException
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughputExceededException
import software.amazon.awssdk.services.dynamodb.model.RequestLimitExceededException

@RestControllerAdvice(assignableTypes = [BalanceController::class])
class RestExceptionHandler {

    private val logger = LoggerFactory.getLogger(javaClass)

    @ExceptionHandler(AccountNotFoundException::class)
    fun handleNotFound(e: AccountNotFoundException): ProblemDetail =
        problem(HttpStatus.NOT_FOUND, "Account not found", "No balance found for account ${e.accountId}.")

    @ExceptionHandler(MethodArgumentTypeMismatchException::class)
    fun handleBadUuid(e: MethodArgumentTypeMismatchException): ProblemDetail =
        problem(HttpStatus.BAD_REQUEST, "Invalid request", "'${e.name}' must be a valid UUID.")

    @ExceptionHandler(
        CallNotPermittedException::class,
        SdkClientException::class,
        ApiCallTimeoutException::class,
        ApiCallAttemptTimeoutException::class,
        ProvisionedThroughputExceededException::class,
        InternalServerErrorException::class,
        RequestLimitExceededException::class,
    )
    fun handleDependencyUnavailable(e: Exception): ProblemDetail {
        logger.warn("Balance read dependency unavailable: {}", e.message)
        return problem(
            HttpStatus.SERVICE_UNAVAILABLE,
            "Service unavailable",
            "The balance store is temporarily unavailable. Please retry shortly.",
        )
    }

    @ExceptionHandler(Exception::class)
    fun handleUnexpected(e: Exception): ProblemDetail {
        logger.error("Unexpected error handling balance request", e)
        return problem(HttpStatus.INTERNAL_SERVER_ERROR, "Internal error", "An unexpected error occurred.")
    }

    private fun problem(status: HttpStatus, title: String, detail: String): ProblemDetail =
        ProblemDetail.forStatusAndDetail(status, detail).apply { this.title = title }
}
