package com.sofi.loans.underwriting.service

import com.sofi.loans.underwriting.events.LoanApplicationSubmitted
import com.sofi.loans.underwriting.events.LoanDecisionMade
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
            LoanApplicationSubmitted(
                eventId = UUID.randomUUID(),
                occurredAt = Instant.now(),
                applicationId = UUID.randomUUID(),
                memberId = UUID.randomUUID(),
                requestedAmountCents = 2500000,
                annualIncomeCents = 12000000,
                creditScore = 720,
                dtiBps = 2800,
            )

        underwritingService.handleApplicationSubmitted(event)
        underwritingService.handleApplicationSubmitted(event)

        assertEquals(1, loanDecisionRepository.count())
        assertEquals(1, processedEventRepository.count())
        verify(loanDecisionKafkaTemplate, times(1)).send(
            org.mockito.ArgumentMatchers.eq("loan.decisions.made"),
            org.mockito.ArgumentMatchers.eq(event.applicationId.toString()),
            org.mockito.ArgumentMatchers.any(),
        )
    }
}
