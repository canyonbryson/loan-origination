package com.sofi.loans.notification.api

import java.time.Instant
import java.util.UUID

data class NotificationResponse(
    val id: UUID,
    val applicationId: UUID,
    val memberId: UUID,
    val channel: String,
    val template: String,
    val status: String,
    val outcome: String,
    val userMessage: String,
    val createdAt: Instant,
)

data class NotificationErrorResponse(
    val timestamp: Instant,
    val status: Int,
    val error: String,
    val message: String,
)
