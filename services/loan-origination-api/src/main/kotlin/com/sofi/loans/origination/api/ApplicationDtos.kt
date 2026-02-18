package com.sofi.loans.origination.api

import com.sofi.loans.origination.domain.ApplicationStatus
import jakarta.validation.constraints.Max
import jakarta.validation.constraints.Min
import jakarta.validation.constraints.NotNull
import java.time.Instant
import java.util.UUID

data class CreateApplicationRequest(
    @field:NotNull
    val memberId: UUID?,
    @field:Min(1)
    val requestedAmountCents: Long,
    @field:Min(1)
    val annualIncomeCents: Long,
    @field:Min(300)
    @field:Max(850)
    val creditScore: Int,
    @field:Min(0)
    @field:Max(10000)
    val dtiBps: Int,
)

data class CreateApplicationResponse(
    val applicationId: UUID,
    val status: ApplicationStatus,
)

data class LoanApplicationResponse(
    val applicationId: UUID,
    val memberId: UUID,
    val requestedAmountCents: Long,
    val annualIncomeCents: Long,
    val creditScore: Int,
    val dtiBps: Int,
    val status: ApplicationStatus,
    val createdAt: Instant,
    val updatedAt: Instant,
)
