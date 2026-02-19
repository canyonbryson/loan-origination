package com.sofi.loans.ledger.service

import com.sofi.loans.ledger.api.ReplayResponse
import com.sofi.loans.ledger.domain.EventLedgerEntity
import com.sofi.loans.ledger.events.TopicNames
import com.sofi.loans.ledger.repository.EventLedgerRepository
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import java.time.Instant
import java.util.UUID

private const val DEFAULT_REPLAY_TOPICS =
    "loan.applications.submitted,loan.fraud.completed,loan.applications.ready,loan.decisions.made,loan.notifications.sent"
private const val DEFAULT_DLT_SUFFIX = ".dlt"

@Service
class ReplayService(
    private val eventLedgerRepository: EventLedgerRepository,
    private val replayPublisher: ReplayPublisher,
    @Value("\${app.ledger.replay.topic-prefix:loan.replay.}")
    private val replayPrefix: String,
    @Value("\${app.ledger.replay.default-topics:$DEFAULT_REPLAY_TOPICS}")
    private val defaultReplayTopicsRaw: String,
    @Value("\${app.kafka.topics.dlt-suffix:$DEFAULT_DLT_SUFFIX}")
    private val dltSuffix: String,
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    fun replay(
        fromOccurredAt: Instant,
        topics: List<String>?,
    ): ReplayResponse {
        val startedAt = Instant.now()
        val sourceTopics = sanitizeTopics(topics)
        if (sourceTopics.isEmpty()) {
            return ReplayResponse(
                replayedCount = 0,
                sourceTopics = emptyList(),
                startedAt = startedAt,
                completedAt = Instant.now(),
            )
        }

        val candidates =
            eventLedgerRepository.findReplayCandidates(
                fromOccurredAt = fromOccurredAt,
                topics = sourceTopics,
                replayPrefix = replayPrefix,
            )

        val replayedCount = publishReplayCandidates(candidates)

        val completedAt = Instant.now()
        logger.info(
            "Replay completed fromOccurredAt={} sourceTopics={} replayedCount={} durationMs={}",
            fromOccurredAt,
            sourceTopics,
            replayedCount,
            completedAt.toEpochMilli() - startedAt.toEpochMilli(),
        )

        return ReplayResponse(
            replayedCount = replayedCount,
            sourceTopics = sourceTopics,
            startedAt = startedAt,
            completedAt = completedAt,
        )
    }

    fun replayLatestSubmittedApplication(): ReplayResponse {
        val startedAt = Instant.now()
        val latestApplicationId =
            eventLedgerRepository.findLatestApplicationIdForReplay(TopicNames.APPLICATIONS_SUBMITTED)
                ?: throw ReplayApplicationNotFoundException("No submitted application available for replay")
        val sourceTopics = replayTopicsIncludingFailures()
        val candidates =
            eventLedgerRepository.findReplayCandidatesForApplication(
                applicationId = latestApplicationId,
                topics = sourceTopics,
                replayPrefix = replayPrefix,
            )
        val replayedCount = publishReplayCandidates(candidates)
        val completedAt = Instant.now()
        logger.info(
            "Replay latest completed applicationId={} sourceTopics={} replayedCount={} durationMs={}",
            latestApplicationId,
            sourceTopics,
            replayedCount,
            completedAt.toEpochMilli() - startedAt.toEpochMilli(),
        )
        return ReplayResponse(
            replayedCount = replayedCount,
            sourceTopics = sourceTopics,
            startedAt = startedAt,
            completedAt = completedAt,
            applicationId = latestApplicationId,
        )
    }

    fun toReplayTopic(sourceTopic: String): String = "$replayPrefix$sourceTopic"

    private fun replayTopicsIncludingFailures(): List<String> {
        val primaryTopics = sanitizeTopics(null)
        val primaryAndFailureTopics = primaryTopics + primaryTopics.map { "$it$dltSuffix" }
        return sanitizeTopics(primaryAndFailureTopics)
    }

    private fun sanitizeTopics(topics: List<String>?): List<String> {
        val defaultReplayTopics = defaultReplayTopicsRaw.split(",")
        val baseTopics = topics?.takeIf { it.isNotEmpty() } ?: defaultReplayTopics
        return baseTopics
            .map { it.trim() }
            .filter { it.isNotBlank() }
            .filterNot { it.startsWith(replayPrefix) }
            .distinct()
    }

    private fun publishReplayCandidates(candidates: List<EventLedgerEntity>): Int {
        var replayedCount = 0
        try {
            candidates.forEach { event ->
                val replayTopic = toReplayTopic(event.topic)
                replayPublisher.publish(
                    topic = replayTopic,
                    key = event.recordKey,
                    payload = event.payload.toString(),
                )
                replayedCount += 1
            }
        } catch (ex: Exception) {
            throw ReplayFailedException(
                message = "Replay failed after publishing $replayedCount event(s)",
                replayedCount = replayedCount,
                cause = ex,
            )
        }
        return replayedCount
    }
}

class ReplayFailedException(
    override val message: String,
    val replayedCount: Int,
    override val cause: Throwable?,
) : RuntimeException(message, cause)

class ReplayApplicationNotFoundException(
    override val message: String,
) : RuntimeException(message)
