package com.sofi.loans.underwriting.events

import java.time.Instant
import java.util.UUID

data class FraudCheckCompleted(
    val eventId: UUID,
    val occurredAt: Instant,
    val schemaVersion: Int = 1,
    val eventType: String = "FraudCheckCompleted",
    val applicationId: UUID,
    val result: String,
    val riskScore: Int,
    val reasonCodes: List<String>,
)
