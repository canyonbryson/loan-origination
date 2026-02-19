package com.sofi.loans.origination.outbox

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.sofi.loans.origination.events.LoanApplicationSubmitted
import com.sofi.loans.origination.events.TopicNames
import com.sofi.loans.origination.testing.KafkaPublishFailureSimulator
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Test
import org.mockito.ArgumentMatchers.any
import org.mockito.ArgumentMatchers.anyString
import org.mockito.ArgumentMatchers.eq
import org.mockito.Mockito
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest
import org.springframework.boot.test.context.TestConfiguration
import org.springframework.boot.test.mock.mockito.MockBean
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Import
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.support.SendResult
import java.time.Instant
import java.util.UUID
import java.util.concurrent.CompletableFuture

@DataJpaTest(
    properties = [
        "spring.flyway.enabled=false",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "app.outbox.publisher.batch-size=20",
        "app.outbox.publisher.max-attempts=2",
        "app.outbox.publisher.initial-backoff-ms=0",
        "app.outbox.publisher.multiplier=2.0",
        "app.outbox.publisher.max-backoff-ms=0",
    ],
)
@Import(OutboxPublisher::class, OutboxPublisherTest.Config::class, KafkaPublishFailureSimulator::class)
class OutboxPublisherTest(
    @Autowired private val outboxPublisher: OutboxPublisher,
    @Autowired private val outboxEventRepository: OutboxEventRepository,
    @Autowired private val objectMapper: ObjectMapper,
    @Autowired private val kafkaPublishFailureSimulator: KafkaPublishFailureSimulator,
) {
    @MockBean
    private lateinit var loanApplicationSubmittedKafkaTemplate: KafkaTemplate<String, LoanApplicationSubmitted>

    @Test
    fun `successful publish marks event as published`() {
        val pending = savePendingOutboxEvent()
        val sendResultFuture = CompletableFuture.completedFuture(mockSendResult())
        Mockito
            .`when`(
                loanApplicationSubmittedKafkaTemplate.send(
                    anyString(),
                    anyString(),
                    any(LoanApplicationSubmitted::class.java),
                ),
            ).thenReturn(sendResultFuture)

        outboxPublisher.publishPendingEvents()

        val updated = outboxEventRepository.findById(pending.id).orElseThrow()
        assertEquals(OutboxStatus.PUBLISHED, updated.status)
        assertNotNull(updated.publishedAt)
        assertEquals(0, updated.attemptCount)
        assertEquals(null, updated.lastError)
        Mockito.verify(loanApplicationSubmittedKafkaTemplate, Mockito.times(1)).send(
            eq(TopicNames.APPLICATIONS_SUBMITTED),
            eq(pending.aggregateId.toString()),
            any(LoanApplicationSubmitted::class.java),
        )
    }

    @Test
    fun `retries failed publish and marks failed after max attempts`() {
        val pending = savePendingOutboxEvent()
        Mockito
            .`when`(
                loanApplicationSubmittedKafkaTemplate.send(
                    anyString(),
                    anyString(),
                    any(LoanApplicationSubmitted::class.java),
                ),
            ).thenReturn(failedFuture("broker down"))

        outboxPublisher.publishPendingEvents()
        val firstFailure = outboxEventRepository.findById(pending.id).orElseThrow()
        assertEquals(OutboxStatus.PENDING, firstFailure.status)
        assertEquals(1, firstFailure.attemptCount)
        assertNotNull(firstFailure.lastError)

        outboxPublisher.publishPendingEvents()
        val secondFailure = outboxEventRepository.findById(pending.id).orElseThrow()
        assertEquals(OutboxStatus.FAILED, secondFailure.status)
        assertEquals(2, secondFailure.attemptCount)
        assertNotNull(secondFailure.lastError)
    }

    @Test
    fun `simulated failure decrements counter and next run can publish`() {
        val pending = savePendingOutboxEvent()
        val sendResultFuture = CompletableFuture.completedFuture(mockSendResult())
        Mockito
            .`when`(
                loanApplicationSubmittedKafkaTemplate.send(
                    anyString(),
                    anyString(),
                    any(LoanApplicationSubmitted::class.java),
                ),
            ).thenReturn(sendResultFuture)

        kafkaPublishFailureSimulator.arm(1)
        outboxPublisher.publishPendingEvents()
        val afterFailure = outboxEventRepository.findById(pending.id).orElseThrow()
        assertEquals(OutboxStatus.PENDING, afterFailure.status)
        assertEquals(1, afterFailure.attemptCount)
        assertEquals(0, kafkaPublishFailureSimulator.remaining())

        outboxPublisher.publishPendingEvents()
        val afterRecovery = outboxEventRepository.findById(pending.id).orElseThrow()
        assertEquals(OutboxStatus.PUBLISHED, afterRecovery.status)
        assertNotNull(afterRecovery.publishedAt)
    }

    private fun savePendingOutboxEvent(): OutboxEventEntity {
        val submittedEvent =
            LoanApplicationSubmitted(
                eventId = UUID.randomUUID(),
                occurredAt = Instant.parse("2026-02-19T00:00:00Z"),
                schemaVersion = 1,
                eventType = "LoanApplicationSubmitted",
                applicationId = UUID.randomUUID(),
                memberId = UUID.randomUUID(),
                requestedAmountCents = 2_500_000,
                annualIncomeCents = 12_000_000,
                creditScore = 720,
                dtiBps = 2800,
            )

        return outboxEventRepository.save(
            OutboxEventEntity(
                id = UUID.randomUUID(),
                aggregateId = submittedEvent.applicationId,
                aggregateType = "LoanApplication",
                eventType = submittedEvent.eventType,
                payload = objectMapper.valueToTree(submittedEvent),
                status = OutboxStatus.PENDING,
                createdAt = Instant.now(),
            ),
        )
    }

    @Suppress("UNCHECKED_CAST")
    private fun mockSendResult(): SendResult<String, LoanApplicationSubmitted> =
        Mockito.mock(SendResult::class.java) as SendResult<String, LoanApplicationSubmitted>

    private fun failedFuture(message: String): CompletableFuture<SendResult<String, LoanApplicationSubmitted>> =
        CompletableFuture<SendResult<String, LoanApplicationSubmitted>>().apply {
            completeExceptionally(IllegalStateException(message))
        }

    @TestConfiguration
    class Config {
        @Bean
        fun objectMapper(): ObjectMapper = jacksonObjectMapper().findAndRegisterModules()
    }
}
