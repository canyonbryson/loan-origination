package com.sofi.loans.fraud.kafka

import com.fasterxml.jackson.databind.ObjectMapper
import com.sofi.loans.fraud.events.LoanApplicationSubmitted
import com.sofi.loans.fraud.events.TopicNames
import com.sofi.loans.fraud.service.FraudService
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.stereotype.Component

@Component
class LoanApplicationSubmittedListener(
    private val fraudService: FraudService,
    private val objectMapper: ObjectMapper,
) {
    @KafkaListener(
        topics = [TopicNames.APPLICATIONS_SUBMITTED],
        containerFactory = "loanApplicationKafkaListenerContainerFactory",
    )
    fun onMessage(record: ConsumerRecord<String, String>) {
        val payload = record.value()
        require(!payload.isNullOrBlank()) {
            "Received empty payload on ${record.topic()} partition=${record.partition()} offset=${record.offset()}"
        }
        val event = objectMapper.readValue(payload, LoanApplicationSubmitted::class.java)
        fraudService.handleApplicationSubmitted(event)
    }
}
