package com.sofi.loans.origination.domain

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.EnumType
import jakarta.persistence.Enumerated
import jakarta.persistence.Id
import jakarta.persistence.Table
import java.time.Instant
import java.util.UUID

@Entity
@Table(name = "loan_applications")
data class LoanApplicationEntity(
    @Id
    @Column(nullable = false)
    val id: UUID,
    @Column(name = "member_id", nullable = false)
    val memberId: UUID,
    @Column(name = "requested_amount_cents", nullable = false)
    val requestedAmountCents: Long,
    @Column(name = "annual_income_cents", nullable = false)
    val annualIncomeCents: Long,
    @Column(name = "credit_score", nullable = false)
    val creditScore: Int,
    @Column(name = "dti_bps", nullable = false)
    val dtiBps: Int,
    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    val status: ApplicationStatus,
    @Column(name = "created_at", nullable = false)
    val createdAt: Instant,
    @Column(name = "updated_at", nullable = false)
    val updatedAt: Instant,
)
