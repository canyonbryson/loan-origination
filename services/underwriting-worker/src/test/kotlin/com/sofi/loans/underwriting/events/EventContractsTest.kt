package com.sofi.loans.underwriting.events

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.UUID

class EventContractsTest {
    private val objectMapper = jacksonObjectMapper().findAndRegisterModules()

    @Test
    fun `event contracts serialize and deserialize round-trip`() {
        val eventId = UUID.randomUUID()
        val applicationId = UUID.randomUUID()
        val memberId = UUID.randomUUID()
        val now = Instant.parse("2026-02-19T00:00:00Z")

        val submitted =
            LoanApplicationSubmitted(
                eventId = eventId,
                occurredAt = now,
                applicationId = applicationId,
                memberId = memberId,
                requestedAmountCents = 2_500_000,
                annualIncomeCents = 12_000_000,
                creditScore = 720,
                dtiBps = 2800,
            )
        assertEquals(submitted, objectMapper.readValue(objectMapper.writeValueAsString(submitted), LoanApplicationSubmitted::class.java))

        val fraud =
            FraudCheckCompleted(
                eventId = eventId,
                occurredAt = now,
                applicationId = applicationId,
                result = "PASS",
                riskScore = 12,
                reasonCodes = listOf("LOW_RISK"),
            )
        assertEquals(fraud, objectMapper.readValue(objectMapper.writeValueAsString(fraud), FraudCheckCompleted::class.java))

        val ready =
            ApplicationReadyForDecision(
                eventId = eventId,
                occurredAt = now,
                applicationId = applicationId,
                fraudResult = "PASS",
                memberId = memberId,
                requestedAmountCents = 2_500_000,
                annualIncomeCents = 12_000_000,
                creditScore = 720,
                dtiBps = 2800,
            )
        assertEquals(ready, objectMapper.readValue(objectMapper.writeValueAsString(ready), ApplicationReadyForDecision::class.java))

        val decision =
            LoanDecisionMade(
                eventId = eventId,
                occurredAt = now,
                applicationId = applicationId,
                memberId = memberId,
                decision = "APPROVED",
                reasonCodes = listOf("CREDIT_OK"),
            )
        assertEquals(decision, objectMapper.readValue(objectMapper.writeValueAsString(decision), LoanDecisionMade::class.java))

        val notification =
            NotificationSent(
                eventId = eventId,
                occurredAt = now,
                applicationId = applicationId,
                memberId = memberId,
                channel = "EMAIL",
                template = "LOAN_DECISION",
                status = "SENT",
            )
        assertEquals(notification, objectMapper.readValue(objectMapper.writeValueAsString(notification), NotificationSent::class.java))
    }

    @Test
    fun `eventType defaults match class contracts`() {
        val now = Instant.parse("2026-02-19T00:00:00Z")
        val eventId = UUID.randomUUID()
        val appId = UUID.randomUUID()
        val memberId = UUID.randomUUID()

        assertEquals(
            "LoanApplicationSubmitted",
            LoanApplicationSubmitted(
                eventId = eventId,
                occurredAt = now,
                applicationId = appId,
                memberId = memberId,
                requestedAmountCents = 1,
                annualIncomeCents = 1,
                creditScore = 700,
                dtiBps = 3000,
            ).eventType,
        )
        assertEquals(
            "FraudCheckCompleted",
            FraudCheckCompleted(
                eventId = eventId,
                occurredAt = now,
                applicationId = appId,
                result = "PASS",
                riskScore = 1,
                reasonCodes = emptyList(),
            ).eventType,
        )
        assertEquals(
            "ApplicationReadyForDecision",
            ApplicationReadyForDecision(
                eventId = eventId,
                occurredAt = now,
                applicationId = appId,
                fraudResult = "PASS",
                memberId = memberId,
                requestedAmountCents = 1,
                annualIncomeCents = 1,
                creditScore = 700,
                dtiBps = 3000,
            ).eventType,
        )
        assertEquals(
            "LoanDecisionMade",
            LoanDecisionMade(
                eventId = eventId,
                occurredAt = now,
                applicationId = appId,
                memberId = memberId,
                decision = "APPROVED",
                reasonCodes = emptyList(),
            ).eventType,
        )
        assertEquals(
            "NotificationSent",
            NotificationSent(
                eventId = eventId,
                occurredAt = now,
                applicationId = appId,
                memberId = memberId,
                channel = "EMAIL",
                template = "TEST",
                status = "SENT",
            ).eventType,
        )
    }

    @Test
    fun `legacy payload without eventType uses default`() {
        val json =
            """
            {
              "eventId": "11111111-1111-1111-1111-111111111111",
              "occurredAt": "2026-02-19T00:00:00Z",
              "schemaVersion": 1,
              "applicationId": "22222222-2222-2222-2222-222222222222",
              "memberId": "33333333-3333-3333-3333-333333333333",
              "requestedAmountCents": 2500000,
              "annualIncomeCents": 12000000,
              "creditScore": 720,
              "dtiBps": 2800
            }
            """.trimIndent()

        val parsed = objectMapper.readValue(json, LoanApplicationSubmitted::class.java)
        assertEquals("LoanApplicationSubmitted", parsed.eventType)
    }

    @Test
    fun `topic constants match canonical values`() {
        assertEquals("loan.applications.submitted", TopicNames.APPLICATIONS_SUBMITTED)
        assertEquals("loan.fraud.completed", TopicNames.FRAUD_COMPLETED)
        assertEquals("loan.applications.ready", TopicNames.APPLICATIONS_READY)
        assertEquals("loan.decisions.made", TopicNames.DECISIONS_MADE)
        assertEquals("loan.notifications.sent", TopicNames.NOTIFICATIONS_SENT)
    }
}
