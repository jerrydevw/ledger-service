package com.ledger.balance.adapter.output.dynamodb

import com.ledger.balance.domain.model.AccountBalance
import com.ledger.balance.domain.model.BalanceUpdateResult
import com.ledger.balance.domain.model.Money
import io.github.resilience4j.circuitbreaker.CircuitBreaker
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest
import java.math.BigDecimal
import java.net.URI
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneId
import java.util.UUID
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertNull

class DynamoDbAccountBalanceIntegrationTest {

    private val tableName = System.getenv("ACCOUNT_BALANCES_TABLE") ?: "AccountBalances"
    private val zone = ZoneId.of("America/Sao_Paulo")

    private val client: DynamoDbClient =
        DynamoDbClient
            .builder()
            .endpointOverride(URI.create(System.getenv("DYNAMODB_ENDPOINT") ?: "http://localhost:8000"))
            .region(Region.of(System.getenv("DYNAMODB_REGION") ?: "us-east-1"))
            .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("local", "local")))
            .build()

    private val repository = DynamoDbAccountBalanceRepository(client, tableName)
    private val provider = DynamoDbAccountBalanceProvider(client, CircuitBreaker.ofDefaults("it"), tableName)

    private lateinit var accountId: UUID
    private val ownerId: UUID = UUID.randomUUID()

    @BeforeEach
    fun setUp() {
        accountId = UUID.randomUUID()
    }

    @AfterEach
    fun tearDown() {
        client.deleteItem(
            DeleteItemRequest.builder().tableName(tableName)
                .key(mapOf("accountId" to AttributeValue.builder().s(accountId.toString()).build()))
                .build(),
        )
    }

    private fun snapshot(timestamp: Long, amount: String) =
        AccountBalance(
            accountId = accountId,
            ownerId = ownerId,
            balance = Money(BigDecimal(amount), "BRL"),
            accountStatus = "ENABLED",
            lastTransactionId = UUID.randomUUID(),
            lastTransactionTimestamp = timestamp,
            updatedAt = OffsetDateTime.now(zone),
            ingestedAt = Instant.now(),
        )

    @Test
    fun `applies a newer event and rejects older or duplicate ones`() {
        assertEquals(BalanceUpdateResult.APPLIED, repository.upsertIfNewer(snapshot(2_000, "200.00")))
        assertEquals(BalanceUpdateResult.SKIPPED_STALE_OR_DUPLICATE, repository.upsertIfNewer(snapshot(1_000, "1.00")))
        assertEquals(BalanceUpdateResult.SKIPPED_STALE_OR_DUPLICATE, repository.upsertIfNewer(snapshot(2_000, "999.00")))
        assertEquals(BalanceUpdateResult.APPLIED, repository.upsertIfNewer(snapshot(3_000, "300.00")))

        val stored = provider.findByAccountId(accountId)!!
        assertEquals(BigDecimal("300.00"), stored.balance.amount)
        assertEquals(3_000, stored.lastTransactionTimestamp)
    }

    @Test
    fun `converges to the max-timestamp snapshot under concurrent writers`() {
        val timestamps = (1..50L).map { it * 1_000 }.shuffled()
        val pool = Executors.newFixedThreadPool(16)

        timestamps.forEach { ts -> pool.submit { repository.upsertIfNewer(snapshot(ts, "$ts.00")) } }
        pool.shutdown()
        check(pool.awaitTermination(30, TimeUnit.SECONDS))

        val stored = provider.findByAccountId(accountId)!!
        assertEquals(50_000, stored.lastTransactionTimestamp)
        assertEquals(BigDecimal("50000.00"), stored.balance.amount)
    }

    @Test
    fun `round-trips every field through the real table`() {
        repository.upsertIfNewer(snapshot(4_000, "12.34"))

        val stored = provider.findByAccountId(accountId)!!
        assertEquals(accountId, stored.accountId)
        assertEquals(ownerId, stored.ownerId)
        assertEquals(BigDecimal("12.34"), stored.balance.amount)
        assertEquals("BRL", stored.balance.currency)
        assertEquals("ENABLED", stored.accountStatus)
        assertEquals(4_000, stored.lastTransactionTimestamp)
    }

    @Test
    fun `returns null for an account with no snapshot`() {
        assertNull(provider.findByAccountId(UUID.randomUUID()))
    }
}
