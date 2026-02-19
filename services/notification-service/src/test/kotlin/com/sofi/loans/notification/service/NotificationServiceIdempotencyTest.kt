package com.sofi.loans.notification.service

import com.sofi.loans.notification.events.LoanDecisionMade
import com.sofi.loans.notification.events.NotificationSent
import com.sofi.loans.notification.events.TopicNames
import com.sofi.loans.notification.repository.NotificationRepository
import com.sofi.loans.notification.repository.ProcessedEventRepository
import com.sofi.loans.notification.testing.KafkaPublishFailureSimulator
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.mockito.ArgumentMatchers.any
import org.mockito.ArgumentMatchers.eq
import org.mockito.Mockito
import org.mockito.Mockito.times
import org.mockito.Mockito.verify
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest
import org.springframework.boot.test.mock.mockito.MockBean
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
    ],
)
@Import(NotificationService::class, NotificationPolicy::class, KafkaPublishFailureSimulator::class)
class NotificationServiceIdempotencyTest(
    @Autowired private val notificationService: NotificationService,
    @Autowired private val notificationRepository: NotificationRepository,
    @Autowired private val processedEventRepository: ProcessedEventRepository,
) {
    @MockBean
    private lateinit var notificationSentKafkaTemplate: KafkaTemplate<String, NotificationSent>

    @Test
    fun `duplicate event is processed once`() {
        Mockito
            .`when`(
                notificationSentKafkaTemplate.send(
                    eq(TopicNames.NOTIFICATIONS_SENT),
                    any(),
                    any(),
                ),
            ).thenReturn(CompletableFuture.completedFuture(mockSendResult()))

        val event =
            LoanDecisionMade(
                eventId = UUID.randomUUID(),
                occurredAt = Instant.now(),
                applicationId = UUID.randomUUID(),
                memberId = UUID.randomUUID(),
                decision = "APPROVED",
                reasonCodes = listOf("CREDIT_OK"),
            )

        notificationService.handleLoanDecision(event)
        notificationService.handleLoanDecision(event)

        assertEquals(1, notificationRepository.count())
        assertEquals(1, processedEventRepository.count())
        verify(notificationSentKafkaTemplate, times(1)).send(
            eq(TopicNames.NOTIFICATIONS_SENT),
            eq(event.applicationId.toString()),
            any(),
        )
    }

    @Test
    fun `different event ids for same application keep side effects idempotent`() {
        Mockito
            .`when`(
                notificationSentKafkaTemplate.send(
                    eq(TopicNames.NOTIFICATIONS_SENT),
                    any(),
                    any(),
                ),
            ).thenReturn(CompletableFuture.completedFuture(mockSendResult()))

        val applicationId = UUID.randomUUID()
        val memberId = UUID.randomUUID()
        val first =
            LoanDecisionMade(
                eventId = UUID.randomUUID(),
                occurredAt = Instant.now(),
                applicationId = applicationId,
                memberId = memberId,
                decision = "APPROVED",
                reasonCodes = listOf("CREDIT_OK"),
            )
        val second = first.copy(eventId = UUID.randomUUID(), occurredAt = Instant.now().plusSeconds(1))

        notificationService.handleLoanDecision(first)
        notificationService.handleLoanDecision(second)

        assertEquals(1, notificationRepository.count())
        assertEquals(2, processedEventRepository.count())
        verify(notificationSentKafkaTemplate, times(1)).send(
            eq(TopicNames.NOTIFICATIONS_SENT),
            eq(applicationId.toString()),
            any(),
        )
    }

    @Suppress("UNCHECKED_CAST")
    private fun mockSendResult(): SendResult<String, NotificationSent> =
        Mockito.mock(SendResult::class.java) as SendResult<String, NotificationSent>
}
