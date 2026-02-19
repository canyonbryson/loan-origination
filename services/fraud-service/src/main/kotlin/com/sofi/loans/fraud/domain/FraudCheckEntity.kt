package com.sofi.loans.fraud.domain

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.Id
import jakarta.persistence.Table
import org.hibernate.annotations.JdbcTypeCode
import org.hibernate.type.SqlTypes
import java.time.Instant
import java.util.UUID

@Entity
@Table(name = "fraud_checks")
data class FraudCheckEntity(
    @Id
    @Column(name = "application_id", nullable = false)
    val applicationId: UUID,
    @Column(nullable = false)
    val result: String,
    @Column(name = "risk_score", nullable = false)
    val riskScore: Int,
    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "reason_codes", nullable = false)
    val reasonCodes: List<String>,
    @Column(name = "created_at", nullable = false)
    val createdAt: Instant,
)
