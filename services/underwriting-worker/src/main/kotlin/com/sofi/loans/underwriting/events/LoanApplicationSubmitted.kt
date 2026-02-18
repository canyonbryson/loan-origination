package com.sofi.loans.underwriting.events

import java.time.Instant
import java.util.UUID

data class LoanApplicationSubmitted(
    val eventId: UUID,
    val occurredAt: Instant,
    val schemaVersion: Int = 1,
    val applicationId: UUID,
    val memberId: UUID,
    val requestedAmountCents: Long,
    val annualIncomeCents: Long,
    val creditScore: Int,
    val dtiBps: Int,
)
