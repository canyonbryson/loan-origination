package com.sofi.loans.notification.repository

import com.sofi.loans.notification.domain.NotificationEntity
import org.springframework.data.jpa.repository.JpaRepository
import java.util.UUID

interface NotificationRepository : JpaRepository<NotificationEntity, UUID> {
    fun findByApplicationId(applicationId: UUID): NotificationEntity?
}
