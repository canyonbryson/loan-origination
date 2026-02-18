package com.sofi.loans.underwriting.api

import com.sofi.loans.underwriting.domain.UnderwritingDecision
import com.sofi.loans.underwriting.exception.DecisionNotFoundException
import com.sofi.loans.underwriting.service.UnderwritingService
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController
import java.time.Instant
import java.util.UUID

data class DecisionResponse(
    val applicationId: UUID,
    val decision: UnderwritingDecision,
    val reasonCodes: List<String>,
    val createdAt: Instant,
)

@RestController
@RequestMapping("/decisions")
class DecisionController(
    private val underwritingService: UnderwritingService,
) {
    @GetMapping("/{applicationId}")
    fun getDecision(
        @PathVariable applicationId: UUID,
    ): DecisionResponse {
        val decision =
            underwritingService.getDecisionByApplicationId(applicationId)
                ?: throw DecisionNotFoundException("Decision for application $applicationId was not found")

        return DecisionResponse(
            applicationId = decision.applicationId,
            decision = decision.decision,
            reasonCodes = decision.reasonCodes,
            createdAt = decision.createdAt,
        )
    }
}
