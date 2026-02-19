package com.sofi.loans.joiner.config

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.streams.processor.TimestampExtractor
import java.time.Instant
import java.time.format.DateTimeParseException

class EventOccurredAtTimestampExtractor(
    private val objectMapper: ObjectMapper,
) : TimestampExtractor {
    override fun extract(
        record: ConsumerRecord<Any?, Any?>,
        partitionTime: Long,
    ): Long {
        val occurredAt =
            parseOccurredAt(record.value())
                ?: parseOccurredAt(record.value()?.toString())
                ?: safeTimestamp(record.timestamp())
                ?: safeTimestamp(partitionTime)
        return occurredAt ?: System.currentTimeMillis()
    }

    private fun parseOccurredAt(value: Any?): Long? =
        when (value) {
            is ByteArray -> parseOccurredAt(value.toString(Charsets.UTF_8))
            is String -> parseOccurredAtFromNode(runCatching { objectMapper.readTree(value) }.getOrNull())
            else -> parseOccurredAtFromNode(runCatching { objectMapper.valueToTree<JsonNode>(value) }.getOrNull())
        }

    private fun parseOccurredAtFromNode(node: JsonNode?): Long? {
        if (node == null) {
            return null
        }

        val occurredAtNode = node.path("occurredAt")
        if (occurredAtNode.isMissingNode || occurredAtNode.isNull) {
            return null
        }

        if (occurredAtNode.isNumber) {
            return toEpochMillis(occurredAtNode.asDouble())
        }

        if (occurredAtNode.isTextual) {
            return parseOccurredAtText(occurredAtNode.asText())
        }

        val epochSecond = occurredAtNode.path("epochSecond")
        val nano = occurredAtNode.path("nano")
        if (epochSecond.isNumber) {
            return Instant
                .ofEpochSecond(epochSecond.asLong(), nano.takeIf { it.isNumber }?.asLong() ?: 0L)
                .toEpochMilli()
        }

        return null
    }

    private fun parseOccurredAtText(value: String): Long? {
        if (value.isBlank()) {
            return null
        }

        return try {
            Instant.parse(value).toEpochMilli()
        } catch (_: DateTimeParseException) {
            value.toDoubleOrNull()?.let { toEpochMillis(it) }
        }
    }

    private fun toEpochMillis(rawValue: Double): Long {
        val asLong = rawValue.toLong()
        return if (asLong < 10_000_000_000L) {
            asLong * 1000L
        } else {
            asLong
        }
    }

    private fun safeTimestamp(timestamp: Long): Long? =
        if (timestamp > 0L) {
            timestamp
        } else {
            null
        }
}
