package com.sofi.loans.underwriting.service

import com.sofi.loans.underwriting.events.ApplicationReadyForDecision
import com.sofi.loans.underwriting.events.LoanDecisionMade
import com.sofi.loans.underwriting.events.TopicNames
import com.sofi.loans.underwriting.repository.LoanDecisionRepository
import com.sofi.loans.underwriting.repository.ProcessedEventRepository
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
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
@Import(UnderwritingService::class, UnderwritingRulesEngine::class)
class UnderwritingServiceIdempotencyTest(
    @Autowired private val underwritingService: UnderwritingService,
    @Autowired private val loanDecisionRepository: LoanDecisionRepository,
    @Autowired private val processedEventRepository: ProcessedEventRepository,
) {
    @MockBean
    private lateinit var loanDecisionKafkaTemplate: KafkaTemplate<String, LoanDecisionMade>

    @Test
    fun `duplicate event is processed once`() {
        val event =
            ApplicationReadyForDecision(
                eventId = UUID.randomUUID(),
                occurredAt = Instant.now(),
                applicationId = UUID.randomUUID(),
                fraudResult = "PASS",
                memberId = UUID.randomUUID(),
                requestedAmountCents = 2500000,
                annualIncomeCents = 12000000,
                creditScore = 720,
                dtiBps = 2800,
            )

        underwritingService.handleApplicationReady(event)
        underwritingService.handleApplicationReady(event)

        assertEquals(1, loanDecisionRepository.count())
        assertEquals(1, processedEventRepository.count())
        verify(loanDecisionKafkaTemplate, times(1)).send(
            org.mockito.ArgumentMatchers.eq(TopicNames.DECISIONS_MADE),
            org.mockito.ArgumentMatchers.eq(event.applicationId.toString()),
            org.mockito.ArgumentMatchers.any(),
        )
    }

    @Test
    fun `different event ids for same application keep side effects idempotent`() {
        val applicationId = UUID.randomUUID()
        val memberId = UUID.randomUUID()
        val first =
            ApplicationReadyForDecision(
                eventId = UUID.randomUUID(),
                occurredAt = Instant.now(),
                applicationId = applicationId,
                fraudResult = "PASS",
                memberId = memberId,
                requestedAmountCents = 2500000,
                annualIncomeCents = 12000000,
                creditScore = 720,
                dtiBps = 2800,
            )
        val second = first.copy(eventId = UUID.randomUUID(), occurredAt = Instant.now().plusSeconds(1))

        underwritingService.handleApplicationReady(first)
        underwritingService.handleApplicationReady(second)

        assertEquals(1, loanDecisionRepository.count())
        assertEquals(2, processedEventRepository.count())
        verify(loanDecisionKafkaTemplate, times(1)).send(
            org.mockito.ArgumentMatchers.eq(TopicNames.DECISIONS_MADE),
            org.mockito.ArgumentMatchers.eq(applicationId.toString()),
            org.mockito.ArgumentMatchers.any(),
        )
    }
}
