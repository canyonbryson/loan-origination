package com.sofi.loans.notification.service

import com.sofi.loans.notification.api.NotificationViewMapper
import org.springframework.stereotype.Component
import org.springframework.transaction.event.TransactionPhase
import org.springframework.transaction.event.TransactionalEventListener

@Component
class NotificationCreatedEventListener(
    private val notificationStreamBroadcaster: NotificationStreamBroadcaster,
    private val notificationViewMapper: NotificationViewMapper,
) {
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    fun onNotificationCreated(event: NotificationCreatedEvent) {
        notificationStreamBroadcaster.broadcast(notificationViewMapper.toResponse(event.notification))
    }
}
