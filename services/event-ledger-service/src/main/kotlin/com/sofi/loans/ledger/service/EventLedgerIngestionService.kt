package com.sofi.loans.ledger.service

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import com.sofi.loans.ledger.api.toApiItem
import com.sofi.loans.ledger.domain.EventLedgerEntity
import com.sofi.loans.ledger.repository.EventLedgerRepository
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.slf4j.LoggerFactory
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.time.Instant
import java.util.UUID

@Service
class EventLedgerIngestionService(
    private val objectMapper: ObjectMapper,
    private val eventLedgerRepository: EventLedgerRepository,
    private val eventStreamBroadcaster: EventStreamBroadcaster,
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    @Transactional
    fun ingest(record: ConsumerRecord<String, String>) {
        if (
            eventLedgerRepository.existsByTopicAndPartitionAndOffset(
                topic = record.topic(),
                partition = record.partition(),
                offset = record.offset(),
            )
        ) {
            logger.info(
                "Skipping duplicate ledger record topic={} partition={} offset={}",
                record.topic(),
                record.partition(),
                record.offset(),
            )
            return
        }

        val payloadInfo = parsePayload(record.value())

        val occurredAt = extractInstant(payloadInfo.jsonNode, "occurredAt") ?: recordTimestamp(record)
        val eventId = extractUuid(payloadInfo.jsonNode, "eventId") ?: deterministicEventId(record)
        val eventType = payloadInfo.jsonNode.path("eventType").asText().ifBlank { UNKNOWN_EVENT_TYPE }
        val applicationId = extractUuid(payloadInfo.jsonNode, "applicationId")

        val entity =
            EventLedgerEntity(
                id = UUID.randomUUID(),
                topic = record.topic(),
                partition = record.partition(),
                offset = record.offset(),
                recordKey = record.key(),
                eventType = eventType,
                eventId = eventId,
                applicationId = applicationId,
                occurredAt = occurredAt,
                payload = payloadInfo.jsonNode,
                ingestedAt = Instant.now(),
            )

        try {
            val saved = eventLedgerRepository.save(entity)
            eventStreamBroadcaster.broadcast(saved.toApiItem())
        } catch (ex: DataIntegrityViolationException) {
            logger.info(
                "Skipping duplicate ledger record topic={} partition={} offset={}",
                record.topic(),
                record.partition(),
                record.offset(),
            )
        }
    }

    private fun parsePayload(rawPayload: String?): ParsedPayload {
        if (rawPayload.isNullOrBlank()) {
            val fallback = objectMapper.createObjectNode()
            fallback.put("rawPayload", "")
            fallback.put("parseError", "Payload is blank")
            return ParsedPayload(fallback)
        }

        return try {
            ParsedPayload(objectMapper.readTree(rawPayload))
        } catch (ex: Exception) {
            val fallback = objectMapper.createObjectNode()
            fallback.put("rawPayload", rawPayload)
            fallback.put("parseError", ex.message ?: "Unable to parse payload as JSON")
            ParsedPayload(fallback)
        }
    }

    private fun extractUuid(
        node: JsonNode,
        fieldName: String,
    ): UUID? {
        val value = node.path(fieldName).asText()
        return runCatching { UUID.fromString(value) }.getOrNull()
    }

    private fun extractInstant(
        node: JsonNode,
        fieldName: String,
    ): Instant? {
        val value = node.path(fieldName).asText()
        return runCatching { Instant.parse(value) }.getOrNull()
    }

    private fun deterministicEventId(record: ConsumerRecord<String, String>): UUID {
        val seed = "${record.topic()}|${record.partition()}|${record.offset()}"
        return UUID.nameUUIDFromBytes(seed.toByteArray())
    }

    private fun recordTimestamp(record: ConsumerRecord<String, String>): Instant {
        val timestamp = record.timestamp()
        return if (timestamp > 0) Instant.ofEpochMilli(timestamp) else Instant.now()
    }

    private data class ParsedPayload(
        val jsonNode: ObjectNode,
    ) {
        constructor(jsonNode: JsonNode) : this(
            if (jsonNode is ObjectNode) {
                jsonNode
            } else {
                val wrapped = com.fasterxml.jackson.databind.node.JsonNodeFactory.instance.objectNode()
                wrapped.set<JsonNode>("payload", jsonNode)
                wrapped
            },
        )
    }

    companion object {
        private const val UNKNOWN_EVENT_TYPE = "UnknownEvent"
    }
}
