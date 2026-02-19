package com.sofi.loans.underwriting.events

import java.time.Instant
import java.util.UUID

data class LoanDecisionMade(
    val eventId: UUID,
    val occurredAt: Instant,
    val schemaVersion: Int = 1,
    val eventType: String = "LoanDecisionMade",
    val applicationId: UUID,
    val memberId: UUID,
    val decision: String,
    val reasonCodes: List<String>,
)
