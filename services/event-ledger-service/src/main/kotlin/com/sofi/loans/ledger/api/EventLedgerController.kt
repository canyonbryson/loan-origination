package com.sofi.loans.ledger.api

import com.sofi.loans.ledger.service.EventFilter
import com.sofi.loans.ledger.service.EventLedgerQueryService
import com.sofi.loans.ledger.service.EventStreamBroadcaster
import com.sofi.loans.ledger.service.ReplayService
import jakarta.validation.Valid
import org.springframework.http.MediaType
import org.springframework.validation.annotation.Validated
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter
import java.util.UUID

@RestController
@RequestMapping
@Validated
class EventLedgerController(
    private val eventLedgerQueryService: EventLedgerQueryService,
    private val eventStreamBroadcaster: EventStreamBroadcaster,
    private val replayService: ReplayService,
) {
    @GetMapping("/events")
    fun getEvents(
        @RequestParam(required = false) afterCursor: String?,
        @RequestParam(required = false) limit: Int?,
        @RequestParam(required = false) topic: String?,
        @RequestParam(required = false) eventType: String?,
        @RequestParam(required = false) applicationId: UUID?,
    ): EventsPageResponse {
        val page =
            eventLedgerQueryService.getEvents(
                afterCursorRaw = afterCursor,
                requestedLimit = limit,
                topic = topic,
                eventType = eventType,
                applicationId = applicationId,
            )

        return EventsPageResponse(
            events = page.events,
            nextCursor = page.nextCursor,
            hasMore = page.hasMore,
        )
    }

    @GetMapping(
        "/events/stream",
        produces = [MediaType.TEXT_EVENT_STREAM_VALUE],
    )
    fun streamEvents(
        @RequestParam(required = false) topic: String?,
        @RequestParam(required = false) eventType: String?,
        @RequestParam(required = false) applicationId: UUID?,
    ): SseEmitter =
        eventStreamBroadcaster.register(
            EventFilter(
                topic = topic,
                eventType = eventType,
                applicationId = applicationId,
            ),
        )

    @PostMapping("/replay")
    fun replay(
        @Valid @RequestBody request: ReplayRequest,
    ): ReplayResponse =
        replayService.replay(
            fromOccurredAt = requireNotNull(request.fromOccurredAt) { "fromOccurredAt is required" },
            topics = request.topics,
        )

    @PostMapping("/replay/latest")
    fun replayLatest(): ReplayResponse = replayService.replayLatestSubmittedApplication()
}
