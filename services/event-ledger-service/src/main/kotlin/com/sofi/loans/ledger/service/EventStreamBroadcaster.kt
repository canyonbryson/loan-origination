package com.sofi.loans.ledger.service

import com.sofi.loans.ledger.api.EventLedgerItem
import org.slf4j.LoggerFactory
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter
import java.time.Instant
import java.util.Collections

@Component
class EventStreamBroadcaster {
    private val logger = LoggerFactory.getLogger(javaClass)
    private val subscriptions = Collections.synchronizedSet(mutableSetOf<Subscription>())

    fun register(filter: EventFilter): SseEmitter {
        val emitter = SseEmitter(0L)
        val subscription = Subscription(emitter, filter)
        subscriptions += subscription

        emitter.onCompletion { removeSubscription(subscription) }
        emitter.onTimeout {
            removeSubscription(subscription)
        }
        emitter.onError {
            removeSubscription(subscription)
        }

        return emitter
    }

    fun broadcast(item: EventLedgerItem) {
        val snapshot = synchronized(subscriptions) { subscriptions.toList() }
        snapshot.forEach { subscription ->
            if (!subscription.filter.matches(item)) {
                return@forEach
            }

            try {
                subscription.emitter.send(
                    SseEmitter.event()
                        .name("event")
                        .id(item.id.toString())
                        .data(item),
                )
            } catch (ex: Exception) {
                removeSubscription(subscription)
                logger.debug(
                    "Removing SSE subscription after failed event send filter={} error={}",
                    subscription.filter,
                    ex.message,
                )
            }
        }
    }

    @Scheduled(fixedRateString = "\${app.ledger.sse-heartbeat-ms:15000}")
    fun heartbeat() {
        val snapshot = synchronized(subscriptions) { subscriptions.toList() }
        snapshot.forEach { subscription ->
            try {
                subscription.emitter.send(
                    SseEmitter.event()
                        .name("heartbeat")
                        .data(HeartbeatPayload(Instant.now())),
                )
            } catch (ex: Exception) {
                removeSubscription(subscription)
                logger.debug(
                    "Removing SSE subscription after failed heartbeat filter={} error={}",
                    subscription.filter,
                    ex.message,
                )
            }
        }
    }

    private fun removeSubscription(subscription: Subscription) {
        subscriptions.remove(subscription)
    }

    private data class Subscription(
        val emitter: SseEmitter,
        val filter: EventFilter,
    )

    private data class HeartbeatPayload(
        val at: Instant,
    )
}
