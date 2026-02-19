package com.sofi.loans.ledger.api

import com.fasterxml.jackson.databind.JsonNode
import com.sofi.loans.ledger.domain.EventLedgerEntity
import jakarta.validation.constraints.NotNull
import java.time.Instant
import java.util.UUID

data class EventLedgerItem(
    val id: UUID,
    val topic: String,
    val partition: Int,
    val offset: Long,
    val recordKey: String?,
    val eventType: String,
    val eventId: UUID,
    val applicationId: UUID?,
    val occurredAt: Instant,
    val payload: JsonNode,
    val ingestedAt: Instant,
)

data class EventsPageResponse(
    val events: List<EventLedgerItem>,
    val nextCursor: String?,
    val hasMore: Boolean,
)

data class ReplayRequest(
    @field:NotNull
    val fromOccurredAt: Instant?,
    val topics: List<String>? = null,
)

data class ReplayResponse(
    val replayedCount: Int,
    val sourceTopics: List<String>,
    val startedAt: Instant,
    val completedAt: Instant,
    val applicationId: UUID? = null,
)

fun EventLedgerEntity.toApiItem(): EventLedgerItem =
    EventLedgerItem(
        id = id,
        topic = topic,
        partition = partition,
        offset = offset,
        recordKey = recordKey,
        eventType = eventType,
        eventId = eventId,
        applicationId = applicationId,
        occurredAt = occurredAt,
        payload = payload,
        ingestedAt = ingestedAt,
    )
