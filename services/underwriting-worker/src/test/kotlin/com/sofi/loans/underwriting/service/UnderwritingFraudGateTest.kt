package com.sofi.loans.underwriting.service

import com.sofi.loans.underwriting.domain.UnderwritingDecision
import com.sofi.loans.underwriting.events.ApplicationReadyForDecision
import com.sofi.loans.underwriting.events.LoanDecisionMade
import com.sofi.loans.underwriting.repository.LoanDecisionRepository
import com.sofi.loans.underwriting.repository.ProcessedEventRepository
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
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
class UnderwritingFraudGateTest(
    @Autowired private val underwritingService: UnderwritingService,
    @Autowired private val loanDecisionRepository: LoanDecisionRepository,
    @Autowired private val processedEventRepository: ProcessedEventRepository,
) {
    @MockBean
    private lateinit var loanDecisionKafkaTemplate: KafkaTemplate<String, LoanDecisionMade>

    @Test
    fun `pass fraud result delegates to rules engine`() {
        underwritingService.handleApplicationReady(
            readyEvent(
                fraudResult = "PASS",
                creditScore = 730,
                dtiBps = 3000,
            ),
        )

        val decision = loanDecisionRepository.findAll().single()
        assertEquals(UnderwritingDecision.APPROVED, decision.decision)
        assertEquals(listOf("CREDIT_OK", "DTI_OK"), decision.reasonCodes)
        assertEquals(1L, processedEventRepository.count())
    }

    @Test
    fun `review fraud result overrides rules to review`() {
        underwritingService.handleApplicationReady(
            readyEvent(
                fraudResult = "REVIEW",
                creditScore = 780,
                dtiBps = 2000,
            ),
        )

        val decision = loanDecisionRepository.findAll().single()
        assertEquals(UnderwritingDecision.REVIEW, decision.decision)
        assertEquals(listOf("FRAUD_REVIEW"), decision.reasonCodes)
        assertEquals(1L, processedEventRepository.count())
    }

    @Test
    fun `fail fraud result overrides rules to declined`() {
        underwritingService.handleApplicationReady(
            readyEvent(
                fraudResult = "FAIL",
                creditScore = 780,
                dtiBps = 2000,
            ),
        )

        val decision = loanDecisionRepository.findAll().single()
        assertEquals(UnderwritingDecision.DECLINED, decision.decision)
        assertEquals(listOf("FRAUD_FAIL"), decision.reasonCodes)
        assertEquals(1L, processedEventRepository.count())
    }

    @Test
    fun `unknown fraud result throws and does not persist side effects`() {
        val event =
            readyEvent(
                fraudResult = "SUSPECT",
                creditScore = 780,
                dtiBps = 2000,
            )

        assertThrows(IllegalArgumentException::class.java) {
            underwritingService.handleApplicationReady(event)
        }

        assertEquals(0L, loanDecisionRepository.count())
        assertEquals(0L, processedEventRepository.count())
    }

    private fun readyEvent(
        fraudResult: String,
        creditScore: Int,
        dtiBps: Int,
    ): ApplicationReadyForDecision =
        ApplicationReadyForDecision(
            eventId = UUID.randomUUID(),
            occurredAt = Instant.now(),
            schemaVersion = 1,
            eventType = "ApplicationReadyForDecision",
            applicationId = UUID.randomUUID(),
            fraudResult = fraudResult,
            memberId = UUID.randomUUID(),
            requestedAmountCents = 2_500_000,
            annualIncomeCents = 12_000_000,
            creditScore = creditScore,
            dtiBps = dtiBps,
        )
}
