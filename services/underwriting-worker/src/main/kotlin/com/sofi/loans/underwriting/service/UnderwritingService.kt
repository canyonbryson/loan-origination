package com.sofi.loans.underwriting.service

import com.sofi.loans.underwriting.domain.LoanDecisionEntity
import com.sofi.loans.underwriting.domain.ProcessedEventEntity
import com.sofi.loans.underwriting.events.LoanApplicationSubmitted
import com.sofi.loans.underwriting.events.LoanDecisionMade
import com.sofi.loans.underwriting.events.TopicNames
import com.sofi.loans.underwriting.repository.LoanDecisionRepository
import com.sofi.loans.underwriting.repository.ProcessedEventRepository
import org.slf4j.LoggerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.time.Instant
import java.util.UUID

@Service
class UnderwritingService(
    private val loanDecisionRepository: LoanDecisionRepository,
    private val processedEventRepository: ProcessedEventRepository,
    private val underwritingRulesEngine: UnderwritingRulesEngine,
    private val loanDecisionKafkaTemplate: KafkaTemplate<String, LoanDecisionMade>,
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    @Transactional
    fun handleApplicationSubmitted(event: LoanApplicationSubmitted) {
        if (processedEventRepository.existsById(event.eventId)) {
            logger.info("Skipping duplicate event eventId={} applicationId={}", event.eventId, event.applicationId)
            return
        }

        val existing = loanDecisionRepository.findByApplicationId(event.applicationId)
        if (existing != null) {
            processedEventRepository.save(
                ProcessedEventEntity(
                    eventId = event.eventId,
                    consumer = CONSUMER_NAME,
                    processedAt = Instant.now(),
                ),
            )
            logger.info(
                "Decision already exists, marking event as processed eventId={} applicationId={}",
                event.eventId,
                event.applicationId,
            )
            return
        }

        val started = System.currentTimeMillis()
        val now = Instant.now()
        val decisionResult = underwritingRulesEngine.evaluate(event.creditScore, event.dtiBps)

        val decision =
            loanDecisionRepository.save(
                LoanDecisionEntity(
                    id = UUID.randomUUID(),
                    applicationId = event.applicationId,
                    decision = decisionResult.decision,
                    reasonCodes = decisionResult.reasonCodes,
                    createdAt = now,
                ),
            )

        processedEventRepository.save(
            ProcessedEventEntity(
                eventId = event.eventId,
                consumer = CONSUMER_NAME,
                processedAt = now,
            ),
        )

        val decisionEvent =
            LoanDecisionMade(
                eventId = UUID.randomUUID(),
                occurredAt = now,
                schemaVersion = 1,
                applicationId = decision.applicationId,
                decision = decision.decision.name,
                reasonCodes = decision.reasonCodes,
            )

        loanDecisionKafkaTemplate.send(TopicNames.DECISIONS_MADE, decision.applicationId.toString(), decisionEvent)

        logger.info(
            "Underwriting decision created eventId={} applicationId={} decision={} durationMs={}",
            event.eventId,
            decision.applicationId,
            decision.decision,
            System.currentTimeMillis() - started,
        )
    }

    @Transactional(readOnly = true)
    fun getDecisionByApplicationId(applicationId: UUID): LoanDecisionEntity? =
        loanDecisionRepository.findByApplicationId(applicationId)

    companion object {
        private const val CONSUMER_NAME = "underwriting-worker-v1"
    }
}
