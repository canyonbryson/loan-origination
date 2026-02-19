package com.sofi.loans.notification.api

import com.sofi.loans.notification.exception.NotificationNotFoundException
import com.sofi.loans.notification.service.NotificationQueryService
import com.sofi.loans.notification.service.NotificationStreamBroadcaster
import org.springframework.http.MediaType
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter
import java.util.UUID

@RestController
@RequestMapping("/notifications")
class NotificationController(
    private val notificationQueryService: NotificationQueryService,
    private val notificationStreamBroadcaster: NotificationStreamBroadcaster,
) {
    @GetMapping("/{applicationId}")
    fun getNotification(
        @PathVariable applicationId: UUID,
    ): NotificationResponse =
        notificationQueryService.getByApplicationId(applicationId)
            ?: throw NotificationNotFoundException("Notification for application $applicationId was not found")

    @GetMapping(
        "/stream",
        produces = [MediaType.TEXT_EVENT_STREAM_VALUE],
    )
    fun streamNotifications(
        @RequestParam applicationId: UUID,
    ): SseEmitter = notificationStreamBroadcaster.register(applicationId)
}
