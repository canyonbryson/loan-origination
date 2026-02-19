package com.sofi.loans.ledger.kafka

import com.sofi.loans.ledger.events.TopicNames
import com.sofi.loans.ledger.service.EventLedgerIngestionService
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.slf4j.LoggerFactory
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.stereotype.Component

@Component
class EventLedgerListener(
    private val eventLedgerIngestionService: EventLedgerIngestionService,
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    @KafkaListener(
        topics = [
            TopicNames.APPLICATIONS_SUBMITTED,
            TopicNames.FRAUD_COMPLETED,
            TopicNames.APPLICATIONS_READY,
            TopicNames.DECISIONS_MADE,
            TopicNames.NOTIFICATIONS_SENT,
        ],
        containerFactory = "eventLedgerKafkaListenerContainerFactory",
    )
    fun onPrimaryTopic(record: ConsumerRecord<String, String>) {
        runCatching { eventLedgerIngestionService.ingest(record) }
            .onFailure { ex ->
                logger.error(
                    "Failed to ingest primary record topic={} partition={} offset={} key={} - skipping record",
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    record.key(),
                    ex,
                )
            }
    }

    @KafkaListener(
        topicPattern = "^loan\\..+\\.dlt$",
        containerFactory = "eventLedgerKafkaListenerContainerFactory",
    )
    fun onDltTopic(record: ConsumerRecord<String, String>) {
        runCatching { eventLedgerIngestionService.ingest(record) }
            .onFailure { ex ->
                logger.error(
                    "Failed to ingest DLT record topic={} partition={} offset={} key={} - skipping record",
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    record.key(),
                    ex,
                )
            }
    }
}
