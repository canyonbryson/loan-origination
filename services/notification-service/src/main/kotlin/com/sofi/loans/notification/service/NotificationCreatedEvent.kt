package com.sofi.loans.notification.service

import com.sofi.loans.notification.domain.NotificationEntity

data class NotificationCreatedEvent(
    val notification: NotificationEntity,
)
