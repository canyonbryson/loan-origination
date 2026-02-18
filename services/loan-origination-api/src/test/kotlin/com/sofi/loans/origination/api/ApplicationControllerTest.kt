package com.sofi.loans.origination.api

import com.fasterxml.jackson.databind.ObjectMapper
import com.sofi.loans.origination.application.ApplicationService
import com.sofi.loans.origination.domain.ApplicationStatus
import com.sofi.loans.origination.exception.ApplicationNotFoundException
import com.sofi.loans.origination.exception.GlobalExceptionHandler
import org.junit.jupiter.api.Test
import org.mockito.Mockito.`when`
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest
import org.springframework.boot.test.mock.mockito.MockBean
import org.springframework.context.annotation.Import
import org.springframework.http.MediaType
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.status
import java.time.Instant
import java.util.UUID

@WebMvcTest(ApplicationController::class)
@Import(GlobalExceptionHandler::class)
class ApplicationControllerTest(
    @Autowired private val mockMvc: MockMvc,
    @Autowired private val objectMapper: ObjectMapper,
) {
    @MockBean
    private lateinit var applicationService: ApplicationService

    @Test
    fun `POST applications returns 201`() {
        val applicationId = UUID.randomUUID()
        val memberId = UUID.randomUUID()
        val requestDto =
            CreateApplicationRequest(
                memberId = memberId,
                requestedAmountCents = 2500000,
                annualIncomeCents = 12000000,
                creditScore = 720,
                dtiBps = 2800,
            )
        val request =
            mapOf(
                "memberId" to memberId,
                "requestedAmountCents" to 2500000,
                "annualIncomeCents" to 12000000,
                "creditScore" to 720,
                "dtiBps" to 2800,
            )

        `when`(applicationService.createApplication(requestDto))
            .thenReturn(CreateApplicationResponse(applicationId, ApplicationStatus.SUBMITTED))

        mockMvc
            .perform(
                post("/applications")
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(objectMapper.writeValueAsString(request)),
            ).andExpect(status().isCreated)
            .andExpect(jsonPath("$.applicationId").value(applicationId.toString()))
            .andExpect(jsonPath("$.status").value("SUBMITTED"))
    }

    @Test
    fun `POST applications with invalid payload returns 400`() {
        val invalidPayload =
            mapOf(
                "requestedAmountCents" to 0,
                "annualIncomeCents" to 12000000,
                "creditScore" to 900,
                "dtiBps" to 2800,
            )

        mockMvc
            .perform(
                post("/applications")
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(objectMapper.writeValueAsString(invalidPayload)),
            ).andExpect(status().isBadRequest)
    }

    @Test
    fun `GET applications returns 404 when missing`() {
        val applicationId = UUID.randomUUID()
        `when`(applicationService.getApplication(applicationId))
            .thenThrow(ApplicationNotFoundException("Application not found"))

        mockMvc
            .perform(get("/applications/$applicationId"))
            .andExpect(status().isNotFound)
    }

    @Test
    fun `GET applications returns persisted record`() {
        val applicationId = UUID.randomUUID()
        val memberId = UUID.randomUUID()
        `when`(applicationService.getApplication(applicationId))
            .thenReturn(
                LoanApplicationResponse(
                    applicationId = applicationId,
                    memberId = memberId,
                    requestedAmountCents = 2500000,
                    annualIncomeCents = 12000000,
                    creditScore = 720,
                    dtiBps = 2800,
                    status = ApplicationStatus.SUBMITTED,
                    createdAt = Instant.parse("2026-02-17T20:00:00Z"),
                    updatedAt = Instant.parse("2026-02-17T20:00:00Z"),
                ),
            )

        mockMvc
            .perform(get("/applications/$applicationId"))
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.applicationId").value(applicationId.toString()))
            .andExpect(jsonPath("$.status").value("SUBMITTED"))
    }
}
