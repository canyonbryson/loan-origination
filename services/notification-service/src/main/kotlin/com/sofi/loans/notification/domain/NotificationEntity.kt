package com.sofi.loans.notification.domain

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.Id
import jakarta.persistence.Table
import java.time.Instant
import java.util.UUID

@Entity
@Table(name = "notifications")
data class NotificationEntity(
    @Id
    @Column(nullable = false)
    val id: UUID,
    @Column(name = "member_id", nullable = false)
    val memberId: UUID,
    @Column(name = "application_id", nullable = false, unique = true)
    val applicationId: UUID,
    @Column(nullable = false)
    val channel: String,
    @Column(nullable = false)
    val template: String,
    @Column(nullable = false)
    val status: String,
    @Column(name = "created_at", nullable = false)
    val createdAt: Instant,
)
