package com.sofi.loans.ledger.repository

import com.sofi.loans.ledger.domain.EventLedgerEntity
import org.springframework.data.jpa.repository.JpaRepository
import java.util.UUID

interface EventLedgerRepository : JpaRepository<EventLedgerEntity, UUID>, EventLedgerQueryRepository {
    fun existsByTopicAndPartitionAndOffset(
        topic: String,
        partition: Int,
        offset: Long,
    ): Boolean
}
