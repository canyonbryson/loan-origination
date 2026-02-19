package com.sofi.loans.notification.api

import com.sofi.loans.notification.exception.GlobalExceptionHandler
import com.sofi.loans.notification.service.NotificationQueryService
import com.sofi.loans.notification.service.NotificationStreamBroadcaster
import org.junit.jupiter.api.Test
import org.mockito.Mockito
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest
import org.springframework.boot.test.mock.mockito.MockBean
import org.springframework.context.annotation.Import
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.status
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter
import java.time.Instant
import java.util.UUID

@WebMvcTest(NotificationController::class)
@Import(GlobalExceptionHandler::class)
class NotificationControllerTest(
    @Autowired private val mockMvc: MockMvc,
) {
    @MockBean
    private lateinit var notificationQueryService: NotificationQueryService

    @MockBean
    private lateinit var notificationStreamBroadcaster: NotificationStreamBroadcaster

    @Test
    fun `GET notifications returns notification payload`() {
        val applicationId = UUID.randomUUID()
        Mockito.`when`(notificationQueryService.getByApplicationId(applicationId))
            .thenReturn(
                NotificationResponse(
                    id = UUID.randomUUID(),
                    applicationId = applicationId,
                    memberId = UUID.randomUUID(),
                    channel = "EMAIL",
                    template = "LOAN_APPROVED",
                    status = "SENT",
                    outcome = "APPROVED",
                    userMessage = "Your loan application was approved.",
                    createdAt = Instant.parse("2026-02-19T00:00:00Z"),
                ),
            )

        mockMvc
            .perform(get("/notifications/$applicationId"))
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.applicationId").value(applicationId.toString()))
            .andExpect(jsonPath("$.outcome").value("APPROVED"))
    }

    @Test
    fun `GET notifications returns 404 when missing`() {
        val applicationId = UUID.randomUUID()
        Mockito.`when`(notificationQueryService.getByApplicationId(applicationId)).thenReturn(null)

        mockMvc
            .perform(get("/notifications/$applicationId"))
            .andExpect(status().isNotFound)
            .andExpect(jsonPath("$.status").value(404))
    }

    @Test
    fun `GET notifications returns 400 on invalid uuid`() {
        mockMvc
            .perform(get("/notifications/not-a-uuid"))
            .andExpect(status().isBadRequest)
            .andExpect(jsonPath("$.status").value(400))
    }

    @Test
    fun `GET notifications stream registers subscription for application id`() {
        val applicationId = UUID.randomUUID()
        val emitter = SseEmitter(0L)
        Mockito.`when`(notificationStreamBroadcaster.register(applicationId)).thenReturn(emitter)

        mockMvc
            .perform(get("/notifications/stream").queryParam("applicationId", applicationId.toString()))
            .andExpect(status().isOk)

        Mockito.verify(notificationStreamBroadcaster).register(applicationId)
    }
}
