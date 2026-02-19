package com.sofi.loans.ledger.domain

import com.fasterxml.jackson.databind.JsonNode
import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.Id
import jakarta.persistence.Table
import org.hibernate.annotations.JdbcTypeCode
import org.hibernate.type.SqlTypes
import java.time.Instant
import java.util.UUID

@Entity
@Table(name = "event_ledger")
data class EventLedgerEntity(
    @Id
    @Column(nullable = false)
    val id: UUID,
    @Column(nullable = false)
    val topic: String,
    @Column(name = "\"partition\"", nullable = false)
    val partition: Int,
    @Column(name = "\"offset\"", nullable = false)
    val offset: Long,
    @Column(name = "record_key")
    val recordKey: String?,
    @Column(name = "event_type", nullable = false)
    val eventType: String,
    @Column(name = "event_id", nullable = false)
    val eventId: UUID,
    @Column(name = "application_id")
    val applicationId: UUID?,
    @Column(name = "occurred_at", nullable = false)
    val occurredAt: Instant,
    @JdbcTypeCode(SqlTypes.JSON)
    @Column(nullable = false)
    val payload: JsonNode,
    @Column(name = "ingested_at", nullable = false)
    val ingestedAt: Instant,
)
