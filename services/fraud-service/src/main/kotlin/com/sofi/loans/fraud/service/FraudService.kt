package com.sofi.loans.fraud.service

import com.sofi.loans.fraud.domain.FraudCheckEntity
import com.sofi.loans.fraud.domain.ProcessedEventEntity
import com.sofi.loans.fraud.events.FraudCheckCompleted
import com.sofi.loans.fraud.events.LoanApplicationSubmitted
import com.sofi.loans.fraud.events.TopicNames
import com.sofi.loans.fraud.repository.FraudCheckRepository
import com.sofi.loans.fraud.repository.ProcessedEventRepository
import org.slf4j.LoggerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.time.Instant
import java.util.UUID

@Service
class FraudService(
    private val fraudCheckRepository: FraudCheckRepository,
    private val processedEventRepository: ProcessedEventRepository,
    private val fraudRulesEngine: FraudRulesEngine,
    private val fraudCheckCompletedKafkaTemplate: KafkaTemplate<String, FraudCheckCompleted>,
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    @Transactional
    fun handleApplicationSubmitted(event: LoanApplicationSubmitted) {
        if (processedEventRepository.existsById(event.eventId)) {
            logger.info("Skipping duplicate event eventId={} applicationId={}", event.eventId, event.applicationId)
            return
        }

        if (fraudCheckRepository.findByApplicationId(event.applicationId) != null) {
            processedEventRepository.save(
                ProcessedEventEntity(
                    eventId = event.eventId,
                    consumer = CONSUMER_NAME,
                    processedAt = Instant.now(),
                ),
            )
            logger.info(
                "Fraud check already exists, marking event as processed eventId={} applicationId={}",
                event.eventId,
                event.applicationId,
            )
            return
        }

        val started = System.currentTimeMillis()
        val now = Instant.now()
        val evaluation =
            fraudRulesEngine.evaluate(
                requestedAmountCents = event.requestedAmountCents,
                creditScore = event.creditScore,
                dtiBps = event.dtiBps,
            )

        fraudCheckRepository.save(
            FraudCheckEntity(
                applicationId = event.applicationId,
                result = evaluation.result,
                riskScore = evaluation.riskScore,
                reasonCodes = evaluation.reasonCodes,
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

        val completed =
            FraudCheckCompleted(
                eventId = UUID.randomUUID(),
                occurredAt = now,
                schemaVersion = 1,
                eventType = "FraudCheckCompleted",
                applicationId = event.applicationId,
                result = evaluation.result,
                riskScore = evaluation.riskScore,
                reasonCodes = evaluation.reasonCodes,
            )

        fraudCheckCompletedKafkaTemplate.send(TopicNames.FRAUD_COMPLETED, event.applicationId.toString(), completed)

        logger.info(
            "Fraud check completed eventId={} applicationId={} result={} durationMs={}",
            event.eventId,
            event.applicationId,
            evaluation.result,
            System.currentTimeMillis() - started,
        )
    }

    companion object {
        private const val CONSUMER_NAME = "fraud-service-v1"
    }
}
