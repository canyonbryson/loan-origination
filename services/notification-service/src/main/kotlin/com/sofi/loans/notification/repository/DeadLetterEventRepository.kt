package com.sofi.loans.notification.repository

import com.sofi.loans.notification.domain.DeadLetterEventEntity
import org.springframework.data.jpa.repository.JpaRepository
import java.util.UUID

interface DeadLetterEventRepository : JpaRepository<DeadLetterEventEntity, UUID> {
    fun existsByDltTopicAndPartitionAndOffset(
        dltTopic: String,
        partition: Int,
        offset: Long,
    ): Boolean
}
