package com.sofi.loans.underwriting.events

import java.time.Instant
import java.util.UUID

data class ApplicationReadyForDecision(
    val eventId: UUID,
    val occurredAt: Instant,
    val schemaVersion: Int = 1,
    val eventType: String = "ApplicationReadyForDecision",
    val applicationId: UUID,
    val fraudResult: String,
    val memberId: UUID,
    val requestedAmountCents: Long,
    val annualIncomeCents: Long,
    val creditScore: Int,
    val dtiBps: Int,
)
