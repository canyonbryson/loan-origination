package com.sofi.loans.ledger.kafka

import com.sofi.loans.ledger.events.TopicNames
import com.sofi.loans.ledger.repository.EventLedgerRepository
import com.sofi.loans.ledger.service.EventLedgerIngestionService
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import java.time.Instant
import java.util.UUID

@SpringBootTest(
    properties = [
        "spring.flyway.enabled=false",
        "spring.datasource.url=jdbc:h2:mem:event-ledger-ingest;MODE=PostgreSQL;DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=false",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "spring.kafka.listener.auto-startup=false",
    ],
)
class EventLedgerIngestionIntegrationTest(
    @Autowired private val eventLedgerIngestionService: EventLedgerIngestionService,
    @Autowired private val eventLedgerRepository: EventLedgerRepository,
) {
    @BeforeEach
    fun setUp() {
        eventLedgerRepository.deleteAll()
    }

    @Test
    fun `valid primary event is persisted with extracted metadata`() {
        val eventId = UUID.randomUUID()
        val applicationId = UUID.randomUUID()
        val occurredAt = Instant.parse("2026-02-19T01:02:03Z")
        val payload =
            """
            {
              "eventId":"$eventId",
              "occurredAt":"$occurredAt",
              "eventType":"LoanApplicationSubmitted",
              "schemaVersion":1,
              "applicationId":"$applicationId",
              "memberId":"${UUID.randomUUID()}",
              "requestedAmountCents":2500000,
              "annualIncomeCents":12000000,
              "creditScore":720,
              "dtiBps":2800
            }
            """.trimIndent()

        eventLedgerIngestionService.ingest(
            ConsumerRecord(
                TopicNames.APPLICATIONS_SUBMITTED,
                0,
                7,
                applicationId.toString(),
                payload,
            ),
        )

        val saved = eventLedgerRepository.findAll().single()
        assertEquals(TopicNames.APPLICATIONS_SUBMITTED, saved.topic)
        assertEquals(0, saved.partition)
        assertEquals(7, saved.offset)
        assertEquals(applicationId.toString(), saved.recordKey)
        assertEquals("LoanApplicationSubmitted", saved.eventType)
        assertEquals(eventId, saved.eventId)
        assertEquals(applicationId, saved.applicationId)
        assertEquals(occurredAt, saved.occurredAt)
    }

    @Test
    fun `malformed dlt payload is persisted with fallback metadata and wrapped payload`() {
        val topic = "${TopicNames.DECISIONS_MADE}.dlt"

        eventLedgerIngestionService.ingest(
            ConsumerRecord(
                topic,
                1,
                11,
                UUID.randomUUID().toString(),
                "{bad-json",
            ),
        )

        val saved = eventLedgerRepository.findAll().single()
        val expectedEventId = UUID.nameUUIDFromBytes("$topic|1|11".toByteArray())

        assertEquals(topic, saved.topic)
        assertEquals(expectedEventId, saved.eventId)
        assertEquals("UnknownEvent", saved.eventType)
        assertNotNull(saved.payload.get("rawPayload"))
        assertNotNull(saved.payload.get("parseError"))
        assertEquals("{bad-json", saved.payload.get("rawPayload").asText())
    }

    @Test
    fun `duplicate topic partition offset is ignored`() {
        val record =
            ConsumerRecord(
                TopicNames.NOTIFICATIONS_SENT,
                2,
                42,
                UUID.randomUUID().toString(),
                """
                {
                  "eventType":"NotificationSent",
                  "eventId":"${UUID.randomUUID()}",
                  "applicationId":"${UUID.randomUUID()}",
                  "occurredAt":"2026-02-19T00:00:00Z"
                }
                """.trimIndent(),
            )

        eventLedgerIngestionService.ingest(record)
        eventLedgerIngestionService.ingest(record)

        assertEquals(1L, eventLedgerRepository.count())
    }
}
