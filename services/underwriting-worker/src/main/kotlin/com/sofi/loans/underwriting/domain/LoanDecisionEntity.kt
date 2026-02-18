package com.sofi.loans.underwriting.domain

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.EnumType
import jakarta.persistence.Enumerated
import jakarta.persistence.Id
import jakarta.persistence.Table
import org.hibernate.annotations.JdbcTypeCode
import org.hibernate.type.SqlTypes
import java.time.Instant
import java.util.UUID

@Entity
@Table(name = "loan_decisions")
data class LoanDecisionEntity(
    @Id
    @Column(nullable = false)
    val id: UUID,
    @Column(name = "application_id", nullable = false, unique = true)
    val applicationId: UUID,
    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    val decision: UnderwritingDecision,
    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "reason_codes", nullable = false, columnDefinition = "jsonb")
    val reasonCodes: List<String>,
    @Column(name = "created_at", nullable = false)
    val createdAt: Instant,
)
