package com.sofi.loans.underwriting.api

import com.sofi.loans.underwriting.domain.LoanDecisionEntity
import com.sofi.loans.underwriting.domain.UnderwritingDecision
import com.sofi.loans.underwriting.exception.DecisionNotFoundException
import com.sofi.loans.underwriting.exception.GlobalExceptionHandler
import com.sofi.loans.underwriting.service.UnderwritingService
import org.junit.jupiter.api.Test
import org.mockito.Mockito.`when`
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest
import org.springframework.boot.test.mock.mockito.MockBean
import org.springframework.context.annotation.Import
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.status
import java.time.Instant
import java.util.UUID

@WebMvcTest(DecisionController::class)
@Import(GlobalExceptionHandler::class)
class DecisionControllerTest(
    @Autowired private val mockMvc: MockMvc,
) {
    @MockBean
    private lateinit var underwritingService: UnderwritingService

    @Test
    fun `GET decisions returns decision`() {
        val applicationId = UUID.randomUUID()
        `when`(underwritingService.getDecisionByApplicationId(applicationId))
            .thenReturn(
                LoanDecisionEntity(
                    id = UUID.randomUUID(),
                    applicationId = applicationId,
                    decision = UnderwritingDecision.APPROVED,
                    reasonCodes = listOf("CREDIT_OK", "DTI_OK"),
                    createdAt = Instant.parse("2026-02-17T20:00:00Z"),
                ),
            )

        mockMvc
            .perform(get("/decisions/$applicationId"))
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.decision").value("APPROVED"))
    }

    @Test
    fun `GET decisions returns 404 when missing`() {
        val applicationId = UUID.randomUUID()
        `when`(underwritingService.getDecisionByApplicationId(applicationId))
            .thenThrow(DecisionNotFoundException("Decision not found"))

        mockMvc
            .perform(get("/decisions/$applicationId"))
            .andExpect(status().isNotFound)
    }
}
