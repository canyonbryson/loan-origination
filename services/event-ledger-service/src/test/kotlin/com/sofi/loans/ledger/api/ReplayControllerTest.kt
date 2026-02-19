package com.sofi.loans.ledger.api

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import com.sofi.loans.ledger.domain.EventLedgerEntity
import com.sofi.loans.ledger.repository.EventLedgerRepository
import com.sofi.loans.ledger.service.ReplayPublisher
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.context.TestConfiguration
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Primary
import org.springframework.http.MediaType
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.post
import java.time.Instant
import java.util.UUID

@SpringBootTest(
    properties = [
        "spring.flyway.enabled=false",
        "spring.datasource.url=jdbc:h2:mem:event-ledger-replay;MODE=PostgreSQL;DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=false",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "spring.kafka.listener.auto-startup=false",
    ],
)
@AutoConfigureMockMvc
class ReplayControllerTest(
    @Autowired private val mockMvc: MockMvc,
    @Autowired private val eventLedgerRepository: EventLedgerRepository,
    @Autowired private val capturingReplayPublisher: CapturingReplayPublisher,
) {
    private val objectMapper = jacksonObjectMapper().findAndRegisterModules()

    @BeforeEach
    fun setUp() {
        eventLedgerRepository.deleteAll()
        capturingReplayPublisher.clear()

        seed("loan.applications.submitted", "2026-02-19T00:00:01Z")
        seed("loan.fraud.completed", "2026-02-19T00:00:02Z")
        seed("loan.decisions.made", "2026-02-19T00:00:03Z")
        seed("loan.decisions.made.dlt", "2026-02-19T00:00:04Z")
        seed("loan.replay.loan.decisions.made", "2026-02-19T00:00:05Z")
    }

    @Test
    fun `default replay scope uses primary topics and excludes replay namespace`() {
        val response =
            mockMvc.post("/replay") {
                contentType = MediaType.APPLICATION_JSON
                content =
                    """
                    {
                      "fromOccurredAt": "2026-02-19T00:00:00Z"
                    }
                    """.trimIndent()
            }.andExpect {
                status { isOk() }
            }.andReturn()

        val body: ReplayResponse = objectMapper.readValue(response.response.contentAsString)
        assertEquals(3, body.replayedCount)
        assertEquals(
            listOf(
                "loan.applications.submitted",
                "loan.fraud.completed",
                "loan.applications.ready",
                "loan.decisions.made",
                "loan.notifications.sent",
            ),
            body.sourceTopics,
        )
        assertEquals(
            listOf(
                "loan.replay.loan.applications.submitted",
                "loan.replay.loan.fraud.completed",
                "loan.replay.loan.decisions.made",
            ),
            capturingReplayPublisher.published.map { it.topic },
        )
    }

    @Test
    fun `custom topics are honored and replay prefixes are excluded`() {
        val response =
            mockMvc.post("/replay") {
                contentType = MediaType.APPLICATION_JSON
                content =
                    """
                    {
                      "fromOccurredAt": "2026-02-19T00:00:00Z",
                      "topics": [
                        "loan.decisions.made.dlt",
                        "loan.replay.loan.decisions.made",
                        "loan.decisions.made"
                      ]
                    }
                    """.trimIndent()
            }.andExpect {
                status { isOk() }
            }.andReturn()

        val body: ReplayResponse = objectMapper.readValue(response.response.contentAsString)
        assertEquals(2, body.replayedCount)
        assertEquals(listOf("loan.decisions.made.dlt", "loan.decisions.made"), body.sourceTopics)
        assertEquals(
            listOf(
                "loan.replay.loan.decisions.made",
                "loan.replay.loan.decisions.made.dlt",
            ),
            capturingReplayPublisher.published.map { it.topic }.sorted(),
        )
    }

    @Test
    fun `latest replay targets most recent submitted application and includes failure topics`() {
        eventLedgerRepository.deleteAll()
        capturingReplayPublisher.clear()

        val olderApplicationId = UUID.randomUUID()
        val latestApplicationId = UUID.randomUUID()

        seed(
            topic = "loan.applications.submitted",
            occurredAt = "2026-02-19T00:00:10Z",
            applicationId = olderApplicationId,
            partition = 0,
            offset = 10,
        )
        seed(
            topic = "loan.applications.submitted",
            occurredAt = "2026-02-19T00:00:10Z",
            applicationId = latestApplicationId,
            partition = 0,
            offset = 11,
        )
        seed(
            topic = "loan.fraud.completed",
            occurredAt = "2026-02-19T00:00:11Z",
            applicationId = latestApplicationId,
        )
        seed(
            topic = "loan.decisions.made",
            occurredAt = "2026-02-19T00:00:12Z",
            applicationId = latestApplicationId,
        )
        seed(
            topic = "loan.decisions.made.dlt",
            occurredAt = "2026-02-19T00:00:13Z",
            applicationId = latestApplicationId,
        )
        seed(
            topic = "loan.replay.loan.decisions.made",
            occurredAt = "2026-02-19T00:00:14Z",
            applicationId = latestApplicationId,
        )
        seed(
            topic = "loan.notifications.sent",
            occurredAt = "2026-02-19T00:00:15Z",
            applicationId = olderApplicationId,
        )

        val response =
            mockMvc.post("/replay/latest") {
                contentType = MediaType.APPLICATION_JSON
            }.andExpect {
                status { isOk() }
            }.andReturn()

        val body: ReplayResponse = objectMapper.readValue(response.response.contentAsString)
        assertEquals(latestApplicationId, body.applicationId)
        assertEquals(4, body.replayedCount)
        assertEquals(
            listOf(
                "loan.applications.submitted",
                "loan.fraud.completed",
                "loan.applications.ready",
                "loan.decisions.made",
                "loan.notifications.sent",
                "loan.applications.submitted.dlt",
                "loan.fraud.completed.dlt",
                "loan.applications.ready.dlt",
                "loan.decisions.made.dlt",
                "loan.notifications.sent.dlt",
            ),
            body.sourceTopics,
        )
        assertEquals(
            listOf(
                "loan.replay.loan.applications.submitted",
                "loan.replay.loan.fraud.completed",
                "loan.replay.loan.decisions.made",
                "loan.replay.loan.decisions.made.dlt",
            ),
            capturingReplayPublisher.published.map { it.topic },
        )
    }

    @Test
    fun `latest replay returns 404 when no submitted application exists`() {
        eventLedgerRepository.deleteAll()
        capturingReplayPublisher.clear()
        seed(topic = "loan.decisions.made", occurredAt = "2026-02-19T00:00:01Z")

        mockMvc.post("/replay/latest") {
            contentType = MediaType.APPLICATION_JSON
        }.andExpect {
            status { isNotFound() }
            jsonPath("$.message") { value("No submitted application available for replay") }
        }
    }

    private fun seed(
        topic: String,
        occurredAt: String,
        applicationId: UUID = UUID.randomUUID(),
        partition: Int = 0,
        offset: Long = UUID.randomUUID().leastSignificantBits and Long.MAX_VALUE,
    ) {
        eventLedgerRepository.save(
            EventLedgerEntity(
                id = UUID.randomUUID(),
                topic = topic,
                partition = partition,
                offset = offset,
                recordKey = UUID.randomUUID().toString(),
                eventType = "AnyEvent",
                eventId = UUID.randomUUID(),
                applicationId = applicationId,
                occurredAt = Instant.parse(occurredAt),
                payload = objectMapper.createObjectNode().put("sourceTopic", topic),
                ingestedAt = Instant.now(),
            ),
        )
    }

    @TestConfiguration
    class ReplayControllerTestConfig {
        @Bean
        @Primary
        fun replayPublisher(): CapturingReplayPublisher = CapturingReplayPublisher()
    }
}

class CapturingReplayPublisher : ReplayPublisher {
    val published = mutableListOf<PublishedReplayEvent>()

    override fun publish(
        topic: String,
        key: String?,
        payload: String,
    ) {
        published += PublishedReplayEvent(topic = topic, key = key, payload = payload)
    }

    fun clear() {
        published.clear()
    }
}

data class PublishedReplayEvent(
    val topic: String,
    val key: String?,
    val payload: String,
)
