package com.sofi.loans.origination.outbox

import com.fasterxml.jackson.databind.JsonNode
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
@Table(name = "outbox_events")
data class OutboxEventEntity(
    @Id
    @Column(nullable = false)
    val id: UUID,
    @Column(name = "aggregate_id", nullable = false)
    val aggregateId: UUID,
    @Column(name = "aggregate_type", nullable = false)
    val aggregateType: String,
    @Column(name = "event_type", nullable = false)
    val eventType: String,
    @JdbcTypeCode(SqlTypes.JSON)
    @Column(nullable = false)
    val payload: JsonNode,
    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    val status: OutboxStatus,
    @Column(name = "created_at", nullable = false)
    val createdAt: Instant,
    @Column(name = "published_at")
    val publishedAt: Instant? = null,
    @Column(name = "attempt_count", nullable = false)
    val attemptCount: Int = 0,
    @Column(name = "last_error")
    val lastError: String? = null,
)
