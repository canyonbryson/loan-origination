package com.sofi.loans.ledger.service

import com.sofi.loans.ledger.api.EventLedgerItem
import com.sofi.loans.ledger.api.toApiItem
import com.sofi.loans.ledger.repository.EventLedgerRepository
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import java.util.UUID

@Service
class EventLedgerQueryService(
    private val eventLedgerRepository: EventLedgerRepository,
    private val eventCursorCodec: EventCursorCodec,
    @Value("\${app.ledger.pagination.default-limit:200}")
    private val defaultLimit: Int,
    @Value("\${app.ledger.pagination.max-limit:500}")
    private val maxLimit: Int,
) {
    fun getEvents(
        afterCursorRaw: String?,
        requestedLimit: Int?,
        topic: String?,
        eventType: String?,
        applicationId: UUID?,
    ): EventPage {
        val afterCursor = afterCursorRaw?.takeIf { it.isNotBlank() }?.let(eventCursorCodec::decode)
        val pageLimit = sanitizeLimit(requestedLimit)
        val rows =
            eventLedgerRepository.findEventsPage(
                afterCursor = afterCursor,
                limit = pageLimit + 1,
                topic = topic?.trim().takeUnless { it.isNullOrBlank() },
                eventType = eventType?.trim().takeUnless { it.isNullOrBlank() },
                applicationId = applicationId,
            )

        val hasMore = rows.size > pageLimit
        val selectedRows = if (hasMore) rows.take(pageLimit) else rows
        val events = selectedRows.map { it.toApiItem() }
        val nextCursor =
            selectedRows.lastOrNull()?.let {
                eventCursorCodec.encode(
                    EventCursor(
                        occurredAt = it.occurredAt,
                        topic = it.topic,
                        partition = it.partition,
                        offset = it.offset,
                    ),
                )
            }

        return EventPage(events = events, nextCursor = if (hasMore) nextCursor else null, hasMore = hasMore)
    }

    private fun sanitizeLimit(requestedLimit: Int?): Int {
        val normalized = requestedLimit ?: defaultLimit
        return normalized.coerceIn(1, maxLimit)
    }
}

data class EventPage(
    val events: List<EventLedgerItem>,
    val nextCursor: String?,
    val hasMore: Boolean,
)
