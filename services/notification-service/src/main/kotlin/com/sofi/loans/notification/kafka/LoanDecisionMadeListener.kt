package com.sofi.loans.notification.kafka

import com.fasterxml.jackson.databind.ObjectMapper
import com.sofi.loans.notification.events.LoanDecisionMade
import com.sofi.loans.notification.events.TopicNames
import com.sofi.loans.notification.service.NotificationService
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.stereotype.Component

@Component
class LoanDecisionMadeListener(
    private val notificationService: NotificationService,
    private val objectMapper: ObjectMapper,
) {
    @KafkaListener(
        topics = [TopicNames.DECISIONS_MADE],
        containerFactory = "loanDecisionKafkaListenerContainerFactory",
    )
    fun onMessage(record: ConsumerRecord<String, String>) {
        val payload = record.value()
        require(!payload.isNullOrBlank()) {
            "Received empty payload on ${record.topic()} partition=${record.partition()} offset=${record.offset()}"
        }
        val event = objectMapper.readValue(payload, LoanDecisionMade::class.java)
        notificationService.handleLoanDecision(event)
    }
}
