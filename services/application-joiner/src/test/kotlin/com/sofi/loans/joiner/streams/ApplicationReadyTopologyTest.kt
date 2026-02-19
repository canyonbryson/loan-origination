package com.sofi.loans.joiner.streams

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.sofi.loans.joiner.config.EventOccurredAtTimestampExtractor
import com.sofi.loans.joiner.config.StreamsSerdeConfig
import com.sofi.loans.joiner.events.ApplicationReadyForDecision
import com.sofi.loans.joiner.events.FraudCheckCompleted
import com.sofi.loans.joiner.events.LoanApplicationSubmitted
import com.sofi.loans.joiner.events.TopicNames
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.StreamsConfig
import org.apache.kafka.streams.TestInputTopic
import org.apache.kafka.streams.TestOutputTopic
import org.apache.kafka.streams.Topology
import org.apache.kafka.streams.TopologyTestDriver
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.Properties
import java.util.UUID

class ApplicationReadyTopologyTest {
    private val objectMapper = jacksonObjectMapper().findAndRegisterModules()
    private val serdeConfig = StreamsSerdeConfig()
    private val submittedSerde = serdeConfig.loanApplicationSubmittedSerde(objectMapper)
    private val fraudSerde = serdeConfig.fraudCheckCompletedSerde(objectMapper)
    private val readySerde = serdeConfig.applicationReadyForDecisionSerde(objectMapper)
    private val timestampExtractor = EventOccurredAtTimestampExtractor(objectMapper)

    @Test
    fun `emits ready event when submitted and fraud events arrive within window`() {
        withTestDriver { submittedTopic, fraudTopic, readyTopic ->
            val appId = UUID.randomUUID()
            val memberId = UUID.randomUUID()
            val started = Instant.parse("2026-02-19T00:00:00Z")

            submittedTopic.pipeInput(
                appId.toString(),
                submittedEvent(
                    eventId = UUID.randomUUID(),
                    occurredAt = started,
                    applicationId = appId,
                    memberId = memberId,
                ),
            )
            fraudTopic.pipeInput(
                appId.toString(),
                fraudEvent(
                    eventId = UUID.randomUUID(),
                    occurredAt = started.plusSeconds(30),
                    applicationId = appId,
                    result = "PASS",
                ),
            )

            val output = readyTopic.readKeyValue()
            assertEquals(appId.toString(), output.key)
            assertEquals(appId, output.value.applicationId)
            assertEquals(memberId, output.value.memberId)
            assertEquals("PASS", output.value.fraudResult)
            assertEquals("ApplicationReadyForDecision", output.value.eventType)
        }
    }

    @Test
    fun `does not emit ready event when only submitted event arrives`() {
        withTestDriver { submittedTopic, _, readyTopic ->
            val appId = UUID.randomUUID()

            submittedTopic.pipeInput(
                appId.toString(),
                submittedEvent(
                    eventId = UUID.randomUUID(),
                    occurredAt = Instant.parse("2026-02-19T00:00:00Z"),
                    applicationId = appId,
                    memberId = UUID.randomUUID(),
                ),
            )

            assertTrue(readyTopic.isEmpty)
        }
    }

    @Test
    fun `does not emit ready event when events are outside join window`() {
        withTestDriver { submittedTopic, fraudTopic, readyTopic ->
            val appId = UUID.randomUUID()
            val started = Instant.parse("2026-02-19T00:00:00Z")

            submittedTopic.pipeInput(
                appId.toString(),
                submittedEvent(
                    eventId = UUID.randomUUID(),
                    occurredAt = started,
                    applicationId = appId,
                    memberId = UUID.randomUUID(),
                ),
            )
            fraudTopic.pipeInput(
                appId.toString(),
                fraudEvent(
                    eventId = UUID.randomUUID(),
                    occurredAt = started.plusSeconds(13 * 60L),
                    applicationId = appId,
                    result = "PASS",
                ),
            )

            assertTrue(readyTopic.isEmpty)
        }
    }

    @Test
    fun `normalizes mismatched keys using applicationId payload`() {
        withTestDriver { submittedTopic, fraudTopic, readyTopic ->
            val appId = UUID.randomUUID()
            val started = Instant.parse("2026-02-19T00:00:00Z")

            submittedTopic.pipeInput(
                "submitted-wrong-key",
                submittedEvent(
                    eventId = UUID.randomUUID(),
                    occurredAt = started,
                    applicationId = appId,
                    memberId = UUID.randomUUID(),
                ),
            )
            fraudTopic.pipeInput(
                "",
                fraudEvent(
                    eventId = UUID.randomUUID(),
                    occurredAt = started.plusSeconds(20),
                    applicationId = appId,
                    result = "REVIEW",
                ),
            )

            val output = readyTopic.readKeyValue()
            assertEquals(appId.toString(), output.key)
            assertEquals("REVIEW", output.value.fraudResult)
        }
    }

    private fun withTestDriver(
        assertion: (
            TestInputTopic<String, LoanApplicationSubmitted>,
            TestInputTopic<String, FraudCheckCompleted>,
            TestOutputTopic<String, ApplicationReadyForDecision>,
        ) -> Unit,
    ) {
        val topology = buildTopology()
        TopologyTestDriver(topology, streamProperties()).use { testDriver ->
            val submittedTopic =
                testDriver.createInputTopic(
                    TopicNames.APPLICATIONS_SUBMITTED,
                    Serdes.String().serializer(),
                    submittedSerde.serializer(),
                )
            val fraudTopic =
                testDriver.createInputTopic(
                    TopicNames.FRAUD_COMPLETED,
                    Serdes.String().serializer(),
                    fraudSerde.serializer(),
                )
            val readyTopic =
                testDriver.createOutputTopic(
                    TopicNames.APPLICATIONS_READY,
                    Serdes.String().deserializer(),
                    readySerde.deserializer(),
                )
            assertion(submittedTopic, fraudTopic, readyTopic)
        }
    }

    private fun buildTopology(): Topology {
        val builder = StreamsBuilder()
        ApplicationReadyTopology().applicationReadyStream(
            streamsBuilder = builder,
            loanApplicationSubmittedSerde = submittedSerde,
            fraudCheckCompletedSerde = fraudSerde,
            applicationReadyForDecisionSerde = readySerde,
            eventOccurredAtTimestampExtractor = timestampExtractor,
            applicationsSubmittedTopic = TopicNames.APPLICATIONS_SUBMITTED,
            fraudCompletedTopic = TopicNames.FRAUD_COMPLETED,
            applicationsReadyTopic = TopicNames.APPLICATIONS_READY,
            joinWindowMinutes = 10,
            joinGraceMinutes = 2,
        )
        return builder.build()
    }

    private fun streamProperties(): Properties =
        Properties().apply {
            put(StreamsConfig.APPLICATION_ID_CONFIG, "application-ready-topology-test")
            put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092")
            put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde::class.java)
            put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.ByteArraySerde::class.java)
            put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0)
        }

    private fun submittedEvent(
        eventId: UUID,
        occurredAt: Instant,
        applicationId: UUID,
        memberId: UUID,
    ): LoanApplicationSubmitted =
        LoanApplicationSubmitted(
            eventId = eventId,
            occurredAt = occurredAt,
            schemaVersion = 1,
            eventType = "LoanApplicationSubmitted",
            applicationId = applicationId,
            memberId = memberId,
            requestedAmountCents = 2_500_000,
            annualIncomeCents = 12_000_000,
            creditScore = 720,
            dtiBps = 2800,
        )

    private fun fraudEvent(
        eventId: UUID,
        occurredAt: Instant,
        applicationId: UUID,
        result: String,
    ): FraudCheckCompleted =
        FraudCheckCompleted(
            eventId = eventId,
            occurredAt = occurredAt,
            schemaVersion = 1,
            eventType = "FraudCheckCompleted",
            applicationId = applicationId,
            result = result,
            riskScore = 200,
            reasonCodes = listOf("RULES_CLEAR"),
        )
}
