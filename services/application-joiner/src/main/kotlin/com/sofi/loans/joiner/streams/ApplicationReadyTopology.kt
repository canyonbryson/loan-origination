package com.sofi.loans.joiner.streams

import com.sofi.loans.joiner.config.EventOccurredAtTimestampExtractor
import com.sofi.loans.joiner.events.ApplicationReadyForDecision
import com.sofi.loans.joiner.events.FraudCheckCompleted
import com.sofi.loans.joiner.events.LoanApplicationSubmitted
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.kstream.Consumed
import org.apache.kafka.streams.kstream.JoinWindows
import org.apache.kafka.streams.kstream.KStream
import org.apache.kafka.streams.kstream.Produced
import org.apache.kafka.streams.kstream.StreamJoined
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.annotation.EnableKafkaStreams
import org.springframework.kafka.support.serializer.JsonSerde
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong

@Configuration
@EnableKafkaStreams
class ApplicationReadyTopology {
    private val logger = LoggerFactory.getLogger(javaClass)
    private val submittedInputCount = AtomicLong(0)
    private val fraudInputCount = AtomicLong(0)
    private val joinedOutputCount = AtomicLong(0)
    private val keyCorrectionCount = AtomicLong(0)

    @Bean
    fun applicationReadyStream(
        streamsBuilder: StreamsBuilder,
        loanApplicationSubmittedSerde: JsonSerde<LoanApplicationSubmitted>,
        fraudCheckCompletedSerde: JsonSerde<FraudCheckCompleted>,
        applicationReadyForDecisionSerde: JsonSerde<ApplicationReadyForDecision>,
        eventOccurredAtTimestampExtractor: EventOccurredAtTimestampExtractor,
        @Value("\${app.kafka.topics.applications-submitted:loan.applications.submitted}")
        applicationsSubmittedTopic: String,
        @Value("\${app.kafka.topics.fraud-completed:loan.fraud.completed}")
        fraudCompletedTopic: String,
        @Value("\${app.kafka.topics.applications-ready:loan.applications.ready}")
        applicationsReadyTopic: String,
        @Value("\${app.kafka.join.window-minutes:10}")
        joinWindowMinutes: Long,
        @Value("\${app.kafka.join.grace-minutes:2}")
        joinGraceMinutes: Long,
    ): KStream<String, ApplicationReadyForDecision> {
        val submittedStream =
            streamsBuilder
                .stream(
                    applicationsSubmittedTopic,
                    Consumed
                        .with(Serdes.String(), loanApplicationSubmittedSerde)
                        .withTimestampExtractor(eventOccurredAtTimestampExtractor),
                ).peek { _, _ -> submittedInputCount.incrementAndGet() }
                .selectKey { key, value ->
                    normalizeKey(key, value.applicationId.toString(), applicationsSubmittedTopic)
                }

        val fraudStream =
            streamsBuilder
                .stream(
                    fraudCompletedTopic,
                    Consumed
                        .with(Serdes.String(), fraudCheckCompletedSerde)
                        .withTimestampExtractor(eventOccurredAtTimestampExtractor),
                ).peek { _, _ -> fraudInputCount.incrementAndGet() }
                .selectKey { key, value ->
                    normalizeKey(key, value.applicationId.toString(), fraudCompletedTopic)
                }

        val readyStream =
            submittedStream.join(
                fraudStream,
                { submitted: LoanApplicationSubmitted, fraud: FraudCheckCompleted ->
                    ApplicationReadyForDecision(
                        eventId = UUID.randomUUID(),
                        occurredAt = maxInstant(submitted.occurredAt, fraud.occurredAt),
                        schemaVersion = 1,
                        eventType = "ApplicationReadyForDecision",
                        applicationId = submitted.applicationId,
                        fraudResult = fraud.result,
                        memberId = submitted.memberId,
                        requestedAmountCents = submitted.requestedAmountCents,
                        annualIncomeCents = submitted.annualIncomeCents,
                        creditScore = submitted.creditScore,
                        dtiBps = submitted.dtiBps,
                    )
                },
                JoinWindows.ofTimeDifferenceAndGrace(
                    Duration.ofMinutes(joinWindowMinutes),
                    Duration.ofMinutes(joinGraceMinutes),
                ),
                StreamJoined.with(Serdes.String(), loanApplicationSubmittedSerde, fraudCheckCompletedSerde),
            )

        readyStream
            .peek { key, _ ->
                val joinedCount = joinedOutputCount.incrementAndGet()
                if (joinedCount % 25L == 0L) {
                    logJoinMetrics("joined-output", key)
                }
            }.to(applicationsReadyTopic, Produced.with(Serdes.String(), applicationReadyForDecisionSerde))

        return readyStream
    }

    private fun normalizeKey(
        recordKey: String?,
        applicationId: String,
        sourceTopic: String,
    ): String {
        if (recordKey.isNullOrBlank() || recordKey != applicationId) {
            val correctionCount = keyCorrectionCount.incrementAndGet()
            logger.warn(
                "Corrected message key topic={} originalKey={} normalizedKey={} correctionCount={}",
                sourceTopic,
                recordKey,
                applicationId,
                correctionCount,
            )
            if (correctionCount % 25L == 0L) {
                logJoinMetrics("key-correction", applicationId)
            }
        }
        return applicationId
    }

    private fun logJoinMetrics(
        trigger: String,
        key: String,
    ) {
        val submitted = submittedInputCount.get()
        val fraud = fraudInputCount.get()
        val joined = joinedOutputCount.get()
        val approximateMisses = (minOf(submitted, fraud) - joined).coerceAtLeast(0L)
        logger.info(
            "Join metrics trigger={} key={} submitted={} fraud={} joined={} approxMisses={} keyCorrections={}",
            trigger,
            key,
            submitted,
            fraud,
            joined,
            approximateMisses,
            keyCorrectionCount.get(),
        )
    }

    private fun maxInstant(
        left: Instant,
        right: Instant,
    ): Instant =
        if (left.isAfter(right)) {
            left
        } else {
            right
        }
}
