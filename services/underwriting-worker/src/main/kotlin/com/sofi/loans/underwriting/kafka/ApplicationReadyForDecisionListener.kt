package com.sofi.loans.underwriting.kafka

import com.fasterxml.jackson.databind.ObjectMapper
import com.sofi.loans.underwriting.events.ApplicationReadyForDecision
import com.sofi.loans.underwriting.events.TopicNames
import com.sofi.loans.underwriting.service.UnderwritingService
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.stereotype.Component

@Component
class ApplicationReadyForDecisionListener(
    private val underwritingService: UnderwritingService,
    private val objectMapper: ObjectMapper,
) {
    @KafkaListener(
        topics = [TopicNames.APPLICATIONS_READY],
        containerFactory = "loanApplicationKafkaListenerContainerFactory",
    )
    fun onMessage(record: ConsumerRecord<String, String>) {
        val payload = record.value()
        require(!payload.isNullOrBlank()) {
            "Received empty payload on ${record.topic()} partition=${record.partition()} offset=${record.offset()}"
        }
        val event = objectMapper.readValue(payload, ApplicationReadyForDecision::class.java)
        underwritingService.handleApplicationReady(event)
    }
}
