package com.sofi.loans.ledger.repository

import com.sofi.loans.ledger.domain.EventLedgerEntity
import com.sofi.loans.ledger.service.EventCursor
import java.time.Instant
import java.util.UUID

interface EventLedgerQueryRepository {
    fun findEventsPage(
        afterCursor: EventCursor?,
        limit: Int,
        topic: String?,
        eventType: String?,
        applicationId: UUID?,
    ): List<EventLedgerEntity>

    fun findReplayCandidates(
        fromOccurredAt: Instant,
        topics: List<String>,
        replayPrefix: String,
    ): List<EventLedgerEntity>

    fun findLatestApplicationIdForReplay(submittedTopic: String): UUID?

    fun findReplayCandidatesForApplication(
        applicationId: UUID,
        topics: List<String>,
        replayPrefix: String,
    ): List<EventLedgerEntity>
}
