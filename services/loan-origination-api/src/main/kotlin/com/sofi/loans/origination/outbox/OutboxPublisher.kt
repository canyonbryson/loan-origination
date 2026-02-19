package com.sofi.loans.origination.outbox

import com.fasterxml.jackson.databind.ObjectMapper
import com.sofi.loans.origination.events.LoanApplicationSubmitted
import com.sofi.loans.origination.events.TopicNames
import com.sofi.loans.origination.testing.KafkaPublishFailureSimulator
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.data.domain.PageRequest
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import org.springframework.transaction.annotation.Transactional
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID
import kotlin.math.pow

@Component
@ConditionalOnProperty(name = ["app.outbox.publisher.enabled"], havingValue = "true", matchIfMissing = true)
class OutboxPublisher(
    private val outboxEventRepository: OutboxEventRepository,
    private val objectMapper: ObjectMapper,
    private val loanApplicationSubmittedKafkaTemplate: KafkaTemplate<String, LoanApplicationSubmitted>,
    private val kafkaPublishFailureSimulator: KafkaPublishFailureSimulator,
    @Value("\${app.outbox.publisher.batch-size:100}")
    private val batchSize: Int,
    @Value("\${app.outbox.publisher.max-attempts:5}")
    private val maxAttempts: Int,
    @Value("\${app.outbox.publisher.initial-backoff-ms:1000}")
    private val initialBackoffMs: Long,
    @Value("\${app.outbox.publisher.multiplier:2.0}")
    private val multiplier: Double,
    @Value("\${app.outbox.publisher.max-backoff-ms:30000}")
    private val maxBackoffMs: Long,
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    @Scheduled(fixedDelayString = "\${app.outbox.publisher.fixed-delay-ms:1000}")
    fun publishPendingEvents() {
        val pending =
            outboxEventRepository.findByStatusOrderByCreatedAtAsc(
                status = OutboxStatus.PENDING,
                pageable = PageRequest.of(0, batchSize.coerceAtLeast(1)),
            )

        if (pending.isEmpty()) {
            return
        }

        val now = Instant.now()
        pending
            .filter { isEligibleForRetry(it, now) }
            .forEach { event ->
                runCatching {
                    processEvent(event.id, now)
                }.onFailure { ex ->
                    logger.error("Outbox processing failed id={} error={}", event.id, ex.message, ex)
                }
            }
    }

    @Transactional
    fun processEvent(
        outboxId: UUID,
        now: Instant = Instant.now(),
    ) {
        val event = outboxEventRepository.findById(outboxId).orElse(null) ?: return
        if (event.status != OutboxStatus.PENDING || !isEligibleForRetry(event, now)) {
            return
        }

        try {
            val topic = resolveTopic(event.eventType)
            val payload = objectMapper.treeToValue(event.payload, LoanApplicationSubmitted::class.java)

            kafkaPublishFailureSimulator.maybeFail("loan.applications.submitted")
            loanApplicationSubmittedKafkaTemplate.send(topic, event.aggregateId.toString(), payload).get()

            outboxEventRepository.save(
                event.copy(
                    status = OutboxStatus.PUBLISHED,
                    publishedAt = now,
                    lastError = null,
                ),
            )
        } catch (ex: Exception) {
            if (ex is InterruptedException) {
                Thread.currentThread().interrupt()
            }

            val nextAttemptCount = event.attemptCount + 1
            val terminal = nextAttemptCount >= maxAttempts
            outboxEventRepository.save(
                event.copy(
                    status = if (terminal) OutboxStatus.FAILED else OutboxStatus.PENDING,
                    attemptCount = nextAttemptCount,
                    lastError = ex.message?.take(MAX_ERROR_LENGTH) ?: ex.javaClass.simpleName,
                ),
            )

            if (terminal) {
                logger.error(
                    "Outbox event permanently failed id={} aggregateId={} attempts={}",
                    event.id,
                    event.aggregateId,
                    nextAttemptCount,
                )
            }
        }
    }

    private fun resolveTopic(eventType: String): String =
        when (eventType) {
            LOAN_APPLICATION_SUBMITTED_EVENT_TYPE -> TopicNames.APPLICATIONS_SUBMITTED
            else -> throw IllegalArgumentException("Unsupported outbox eventType: $eventType")
        }

    private fun isEligibleForRetry(
        event: OutboxEventEntity,
        now: Instant,
    ): Boolean {
        if (event.attemptCount <= 0) {
            return true
        }

        val millisUntilRetry = cumulativeBackoffMillis(event.attemptCount)
        val retryAt = event.createdAt.plus(millisUntilRetry, ChronoUnit.MILLIS)
        return !now.isBefore(retryAt)
    }

    private fun cumulativeBackoffMillis(attemptCount: Int): Long {
        var total = 0L
        for (attempt in 1..attemptCount) {
            total += backoffForAttempt(attempt)
        }
        return total
    }

    private fun backoffForAttempt(attempt: Int): Long {
        if (initialBackoffMs <= 0L) {
            return 0L
        }

        val factor = multiplier.coerceAtLeast(1.0).pow((attempt - 1).toDouble())
        return (initialBackoffMs * factor).toLong().coerceAtMost(maxBackoffMs.coerceAtLeast(0L))
    }

    companion object {
        private const val LOAN_APPLICATION_SUBMITTED_EVENT_TYPE = "LoanApplicationSubmitted"
        private const val MAX_ERROR_LENGTH = 4000
    }
}
