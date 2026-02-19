package com.sofi.loans.ledger.service

import com.fasterxml.jackson.databind.ObjectMapper
import org.springframework.stereotype.Component
import java.time.Instant
import java.util.Base64

@Component
class EventCursorCodec(
    private val objectMapper: ObjectMapper,
) {
    fun encode(cursor: EventCursor): String {
        val payload =
            CursorPayload(
                occurredAt = cursor.occurredAt,
                topic = cursor.topic,
                partition = cursor.partition,
                offset = cursor.offset,
            )
        val bytes = objectMapper.writeValueAsBytes(payload)
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes)
    }

    fun decode(value: String): EventCursor =
        try {
            val decoded = Base64.getUrlDecoder().decode(value)
            val payload = objectMapper.readValue(decoded, CursorPayload::class.java)
            EventCursor(
                occurredAt = payload.occurredAt,
                topic = payload.topic,
                partition = payload.partition,
                offset = payload.offset,
            )
        } catch (ex: Exception) {
            throw IllegalArgumentException("Invalid afterCursor value", ex)
        }

    private data class CursorPayload(
        val occurredAt: Instant,
        val topic: String,
        val partition: Int,
        val offset: Long,
    )
}
