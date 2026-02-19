package com.sofi.loans.origination.outbox

import org.springframework.data.domain.Pageable
import org.springframework.data.jpa.repository.JpaRepository
import java.util.UUID

interface OutboxEventRepository : JpaRepository<OutboxEventEntity, UUID> {
    fun findByStatusOrderByCreatedAtAsc(
        status: OutboxStatus,
        pageable: Pageable,
    ): List<OutboxEventEntity>
}
