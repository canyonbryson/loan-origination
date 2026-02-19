package com.sofi.loans.ledger.service

import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Component

@Component
class KafkaReplayPublisher(
    private val replayKafkaTemplate: KafkaTemplate<String, String>,
) : ReplayPublisher {
    override fun publish(
        topic: String,
        key: String?,
        payload: String,
    ) {
        try {
            if (key == null) {
                replayKafkaTemplate.send(topic, payload).get()
            } else {
                replayKafkaTemplate.send(topic, key, payload).get()
            }
        } catch (ex: InterruptedException) {
            Thread.currentThread().interrupt()
            throw IllegalStateException("Interrupted while publishing replay event", ex)
        } catch (ex: Exception) {
            throw IllegalStateException("Failed to publish replay event", ex)
        }
    }
}
