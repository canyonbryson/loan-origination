package com.sofi.loans.notification.service

import com.sofi.loans.notification.api.NotificationResponse
import com.sofi.loans.notification.api.NotificationViewMapper
import com.sofi.loans.notification.repository.NotificationRepository
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.util.UUID

@Service
class NotificationQueryService(
    private val notificationRepository: NotificationRepository,
    private val notificationViewMapper: NotificationViewMapper,
) {
    @Transactional(readOnly = true)
    fun getByApplicationId(applicationId: UUID): NotificationResponse? =
        notificationRepository.findByApplicationId(applicationId)?.let(notificationViewMapper::toResponse)
}
