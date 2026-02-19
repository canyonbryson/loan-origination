package com.sofi.loans.notification.service

import com.sofi.loans.notification.api.NotificationResponse
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter
import java.time.Instant
import java.util.Collections
import java.util.UUID

@Component
class NotificationStreamBroadcaster {
    private val subscriptions = Collections.synchronizedSet(mutableSetOf<Subscription>())

    fun register(applicationId: UUID): SseEmitter {
        val emitter = SseEmitter(0L)
        val subscription = Subscription(emitter, applicationId)
        subscriptions += subscription

        emitter.onCompletion { subscriptions.remove(subscription) }
        emitter.onTimeout {
            subscriptions.remove(subscription)
            emitter.complete()
        }
        emitter.onError {
            subscriptions.remove(subscription)
            emitter.complete()
        }

        return emitter
    }

    fun broadcast(notification: NotificationResponse) {
        val snapshot = synchronized(subscriptions) { subscriptions.toList() }
        snapshot.forEach { subscription ->
            if (subscription.applicationId != notification.applicationId) {
                return@forEach
            }

            try {
                subscription.emitter.send(
                    SseEmitter.event()
                        .name("notification")
                        .id(notification.id.toString())
                        .data(notification),
                )
            } catch (_: Exception) {
                subscriptions.remove(subscription)
                subscription.emitter.complete()
            }
        }
    }

    @Scheduled(fixedRateString = "\${app.notification.sse-heartbeat-ms:15000}")
    fun heartbeat() {
        val snapshot = synchronized(subscriptions) { subscriptions.toList() }
        snapshot.forEach { subscription ->
            try {
                subscription.emitter.send(
                    SseEmitter.event()
                        .name("heartbeat")
                        .data(HeartbeatPayload(Instant.now())),
                )
            } catch (_: Exception) {
                subscriptions.remove(subscription)
                subscription.emitter.complete()
            }
        }
    }

    private data class Subscription(
        val emitter: SseEmitter,
        val applicationId: UUID,
    )

    private data class HeartbeatPayload(
        val at: Instant,
    )
}
