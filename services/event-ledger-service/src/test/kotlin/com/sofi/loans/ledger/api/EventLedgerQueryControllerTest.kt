package com.sofi.loans.ledger.api

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import com.sofi.loans.ledger.domain.EventLedgerEntity
import com.sofi.loans.ledger.repository.EventLedgerRepository
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.http.MediaType
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.get
import java.time.Instant
import java.util.UUID

@SpringBootTest(
    properties = [
        "spring.flyway.enabled=false",
        "spring.datasource.url=jdbc:h2:mem:event-ledger-query;MODE=PostgreSQL;DB_CLOSE_DELAY=-1;DATABASE_TO_UPPER=false",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "spring.kafka.listener.auto-startup=false",
    ],
)
@AutoConfigureMockMvc
class EventLedgerQueryControllerTest(
    @Autowired private val mockMvc: MockMvc,
    @Autowired private val eventLedgerRepository: EventLedgerRepository,
) {
    private val objectMapper = jacksonObjectMapper().findAndRegisterModules()

    @BeforeEach
    fun setUp() {
        eventLedgerRepository.deleteAll()

        val applicationIdA = UUID.fromString("11111111-1111-1111-1111-111111111111")
        val applicationIdB = UUID.fromString("22222222-2222-2222-2222-222222222222")

        seed("loan.applications.submitted", 0, 1, "LoanApplicationSubmitted", applicationIdA, "2026-02-19T00:00:01Z")
        seed("loan.fraud.completed", 0, 2, "FraudCheckCompleted", applicationIdA, "2026-02-19T00:00:02Z")
        seed("loan.decisions.made", 1, 1, "LoanDecisionMade", applicationIdB, "2026-02-19T00:00:02Z")
    }

    @Test
    fun `cursor pagination returns deterministic ordered pages`() {
        val firstResponse =
            mockMvc.get("/events") {
                param("limit", "2")
                accept = MediaType.APPLICATION_JSON
            }.andExpect {
                status { isOk() }
            }.andReturn()

        val firstBody: EventsPageResponse = objectMapper.readValue(firstResponse.response.contentAsString)
        assertEquals(2, firstBody.events.size)
        assertEquals("loan.applications.submitted", firstBody.events[0].topic)
        assertEquals("loan.decisions.made", firstBody.events[1].topic)
        assertEquals(true, firstBody.hasMore)
        assertNotNull(firstBody.nextCursor)

        val secondResponse =
            mockMvc.get("/events") {
                param("limit", "2")
                param("afterCursor", requireNotNull(firstBody.nextCursor))
                accept = MediaType.APPLICATION_JSON
            }.andExpect {
                status { isOk() }
            }.andReturn()

        val secondBody: EventsPageResponse = objectMapper.readValue(secondResponse.response.contentAsString)
        assertEquals(1, secondBody.events.size)
        assertEquals("loan.fraud.completed", secondBody.events[0].topic)
        assertEquals(false, secondBody.hasMore)
        assertEquals(null, secondBody.nextCursor)
    }

    @Test
    fun `filters and max limit cap are applied`() {
        val filteredResponse =
            mockMvc.get("/events") {
                param("topic", "loan.fraud.completed")
                param("eventType", "FraudCheckCompleted")
                param("applicationId", "11111111-1111-1111-1111-111111111111")
                param("limit", "999")
                accept = MediaType.APPLICATION_JSON
            }.andExpect {
                status { isOk() }
            }.andReturn()

        val body: EventsPageResponse = objectMapper.readValue(filteredResponse.response.contentAsString)
        assertEquals(1, body.events.size)
        assertEquals("loan.fraud.completed", body.events.single().topic)
    }

    private fun seed(
        topic: String,
        partition: Int,
        offset: Long,
        eventType: String,
        applicationId: UUID,
        occurredAt: String,
    ) {
        val now = Instant.parse("2026-02-19T05:00:00Z")
        eventLedgerRepository.save(
            EventLedgerEntity(
                id = UUID.randomUUID(),
                topic = topic,
                partition = partition,
                offset = offset,
                recordKey = applicationId.toString(),
                eventType = eventType,
                eventId = UUID.randomUUID(),
                applicationId = applicationId,
                occurredAt = Instant.parse(occurredAt),
                payload = objectMapper.createObjectNode().put("eventType", eventType),
                ingestedAt = now,
            ),
        )
    }
}
