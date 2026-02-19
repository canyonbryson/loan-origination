package com.sofi.loans.notification.events

import java.time.Instant
import java.util.UUID

data class NotificationSent(
    val eventId: UUID,
    val occurredAt: Instant,
    val schemaVersion: Int = 1,
    val eventType: String = "NotificationSent",
    val applicationId: UUID,
    val memberId: UUID,
    val channel: String,
    val template: String,
    val status: String,
)
