package com.sofi.loans.underwriting.repository

import com.sofi.loans.underwriting.domain.DeadLetterEventEntity
import org.springframework.data.jpa.repository.JpaRepository
import java.util.UUID

interface DeadLetterEventRepository : JpaRepository<DeadLetterEventEntity, UUID> {
    fun existsByDltTopicAndPartitionAndOffset(
        dltTopic: String,
        partition: Int,
        offset: Long,
    ): Boolean
}
