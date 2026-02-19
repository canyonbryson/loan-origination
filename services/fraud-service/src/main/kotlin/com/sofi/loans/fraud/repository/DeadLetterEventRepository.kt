package com.sofi.loans.fraud.repository

import com.sofi.loans.fraud.domain.DeadLetterEventEntity
import org.springframework.data.jpa.repository.JpaRepository
import java.util.UUID

interface DeadLetterEventRepository : JpaRepository<DeadLetterEventEntity, UUID> {
    fun existsByDltTopicAndPartitionAndOffset(
        dltTopic: String,
        partition: Int,
        offset: Long,
    ): Boolean
}
