package com.sofi.loans.underwriting.domain

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.Id
import jakarta.persistence.Table
import java.time.Instant
import java.util.UUID

@Entity
@Table(name = "dead_letter_events")
data class DeadLetterEventEntity(
    @Id
    @Column(nullable = false)
    val id: UUID,
    @Column(name = "original_topic", nullable = false)
    val originalTopic: String,
    @Column(name = "dlt_topic", nullable = false)
    val dltTopic: String,
    @Column(name = "record_key")
    val recordKey: String?,
    @Column(nullable = false, columnDefinition = "TEXT")
    val payload: String,
    @Column(name = "error_message", columnDefinition = "TEXT")
    val errorMessage: String?,
    @Column(nullable = false)
    val partition: Int,
    @Column(name = "\"offset\"", nullable = false)
    val offset: Long,
    @Column(name = "created_at", nullable = false)
    val createdAt: Instant,
)
