package com.sofi.loans.fraud.service

import com.sofi.loans.fraud.events.FraudCheckCompleted
import com.sofi.loans.fraud.events.LoanApplicationSubmitted
import com.sofi.loans.fraud.events.TopicNames
import com.sofi.loans.fraud.repository.FraudCheckRepository
import com.sofi.loans.fraud.repository.ProcessedEventRepository
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.mockito.ArgumentMatchers.any
import org.mockito.ArgumentMatchers.eq
import org.mockito.Mockito.times
import org.mockito.Mockito.verify
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest
import org.springframework.boot.test.mock.mockito.MockBean
import org.springframework.context.annotation.Import
import org.springframework.kafka.core.KafkaTemplate
import java.time.Instant
import java.util.UUID

@DataJpaTest(
    properties = [
        "spring.flyway.enabled=false",
        "spring.jpa.hibernate.ddl-auto=create-drop",
    ],
)
@Import(FraudService::class, FraudRulesEngine::class)
class FraudServiceIdempotencyTest(
    @Autowired private val fraudService: FraudService,
    @Autowired private val fraudCheckRepository: FraudCheckRepository,
    @Autowired private val processedEventRepository: ProcessedEventRepository,
) {
    @MockBean
    private lateinit var fraudCheckCompletedKafkaTemplate: KafkaTemplate<String, FraudCheckCompleted>

    @Test
    fun `duplicate event is processed once`() {
        val event =
            LoanApplicationSubmitted(
                eventId = UUID.randomUUID(),
                occurredAt = Instant.now(),
                applicationId = UUID.randomUUID(),
                memberId = UUID.randomUUID(),
                requestedAmountCents = 2_500_000,
                annualIncomeCents = 12_000_000,
                creditScore = 720,
                dtiBps = 2800,
            )

        fraudService.handleApplicationSubmitted(event)
        fraudService.handleApplicationSubmitted(event)

        assertEquals(1, fraudCheckRepository.count())
        assertEquals(1, processedEventRepository.count())
        verify(fraudCheckCompletedKafkaTemplate, times(1)).send(
            eq(TopicNames.FRAUD_COMPLETED),
            eq(event.applicationId.toString()),
            any(),
        )
    }

    @Test
    fun `different event ids for same application keep side effects idempotent`() {
        val applicationId = UUID.randomUUID()
        val memberId = UUID.randomUUID()
        val first =
            LoanApplicationSubmitted(
                eventId = UUID.randomUUID(),
                occurredAt = Instant.now(),
                applicationId = applicationId,
                memberId = memberId,
                requestedAmountCents = 2_500_000,
                annualIncomeCents = 12_000_000,
                creditScore = 720,
                dtiBps = 2800,
            )
        val second = first.copy(eventId = UUID.randomUUID(), occurredAt = Instant.now().plusSeconds(1))

        fraudService.handleApplicationSubmitted(first)
        fraudService.handleApplicationSubmitted(second)

        assertEquals(1, fraudCheckRepository.count())
        assertEquals(2, processedEventRepository.count())
        verify(fraudCheckCompletedKafkaTemplate, times(1)).send(
            eq(TopicNames.FRAUD_COMPLETED),
            eq(applicationId.toString()),
            any(),
        )
    }
}
