package com.ledger.balance.adapter.input.web

import com.ledger.balance.domain.exception.AccountNotFoundException
import com.ledger.balance.domain.model.AccountBalance
import com.ledger.balance.domain.model.Money
import com.ledger.balance.port.input.GetAccountBalanceUseCase
import org.junit.jupiter.api.Test
import software.amazon.awssdk.core.exception.SdkClientException
import software.amazon.awssdk.services.dynamodb.model.ResourceNotFoundException
import org.mockito.BDDMockito.given
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest
import org.springframework.context.annotation.Import
import org.springframework.http.MediaType
import org.springframework.test.context.bean.override.mockito.MockitoBean
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.get
import org.springframework.test.web.servlet.post
import java.math.BigDecimal
import java.time.Instant
import java.time.OffsetDateTime
import java.util.UUID
import kotlin.test.assertTrue

@WebMvcTest(BalanceController::class)
@Import(RestExceptionHandler::class)
class BalanceControllerTest(
    @Autowired private val mockMvc: MockMvc,
) {

    @MockitoBean
    private lateinit var getAccountBalanceUseCase: GetAccountBalanceUseCase

    private val accountId = UUID.fromString("5b19c8b6-0cc4-4c72-a989-0c2ee15fa975")

    private fun snapshot() = AccountBalance(
        accountId = accountId,
        ownerId = UUID.fromString("315e3cfe-f4af-4cd2-b298-a449e614349a"),
        balance = Money(BigDecimal("183.12"), "BRL"),
        accountStatus = "ENABLED",
        lastTransactionId = UUID.fromString("8e8ae808-b154-48b5-9f3e-553935cc4543"),
        lastTransactionTimestamp = 1_751_641_364_589_998,
        updatedAt = OffsetDateTime.parse("2025-07-04T12:02:44.589998-03:00"),
        ingestedAt = Instant.parse("2026-08-29T10:15:30Z"),
    )

    @Test
    fun `returns 200 with the exact contract shape`() {
        given(getAccountBalanceUseCase.byAccountId(accountId)).willReturn(snapshot())

        mockMvc.get("/balances/$accountId").andExpect {
            status { isOk() }
            content { contentType(MediaType.APPLICATION_JSON) }
            jsonPath("$.id") { value("5b19c8b6-0cc4-4c72-a989-0c2ee15fa975") }
            jsonPath("$.owner") { value("315e3cfe-f4af-4cd2-b298-a449e614349a") }
            jsonPath("$.balance.amount") { value(183.12) }
            jsonPath("$.balance.currency") { value("BRL") }
            jsonPath("$.updated_at") { value("2025-07-04T12:02:44.589-03:00") }
        }
    }

    @Test
    fun `serializes the amount on the wire without altering its scale`() {
        given(getAccountBalanceUseCase.byAccountId(accountId))
            .willReturn(snapshot().copy(balance = Money(BigDecimal("100.00"), "BRL")))

        val body = mockMvc.get("/balances/$accountId")
            .andExpect { status { isOk() } }
            .andReturn().response.contentAsString

        assertTrue(body.contains("\"amount\":100.00"), "expected raw amount 100.00, got: $body")
    }

    @Test
    fun `returns 404 problem+json when the account is unknown`() {
        given(getAccountBalanceUseCase.byAccountId(accountId)).willThrow(AccountNotFoundException(accountId))

        mockMvc.get("/balances/$accountId").andExpect {
            status { isNotFound() }
            content { contentType(MediaType.APPLICATION_PROBLEM_JSON) }
            jsonPath("$.title") { value("Account not found") }
            jsonPath("$.status") { value(404) }
        }
    }

    @Test
    fun `returns 400 when the path variable is not a UUID`() {
        mockMvc.get("/balances/not-a-uuid").andExpect {
            status { isBadRequest() }
            content { contentType(MediaType.APPLICATION_PROBLEM_JSON) }
            jsonPath("$.status") { value(400) }
        }
    }

    @Test
    fun `maps a transient SDK failure to 503`() {
        given(getAccountBalanceUseCase.byAccountId(accountId))
            .willThrow(SdkClientException.builder().message("connection reset").build())

        mockMvc.get("/balances/$accountId").andExpect {
            status { isServiceUnavailable() }
            content { contentType(MediaType.APPLICATION_PROBLEM_JSON) }
            jsonPath("$.title") { value("Service unavailable") }
        }
    }

    @Test
    fun `maps a non-transient SDK failure to 500`() {
        given(getAccountBalanceUseCase.byAccountId(accountId))
            .willThrow(ResourceNotFoundException.builder().message("no such table").build())

        mockMvc.get("/balances/$accountId").andExpect {
            status { isInternalServerError() }
            jsonPath("$.status") { value(500) }
        }
    }

    @Test
    fun `rejects unsupported HTTP methods`() {
        mockMvc.post("/balances/$accountId").andExpect {
            status { isMethodNotAllowed() }
        }
    }
}
