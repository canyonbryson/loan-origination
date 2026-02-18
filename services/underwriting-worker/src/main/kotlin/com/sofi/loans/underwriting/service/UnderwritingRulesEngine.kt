package com.sofi.loans.underwriting.service

import com.sofi.loans.underwriting.domain.UnderwritingDecision
import org.springframework.stereotype.Component

data class DecisionResult(
    val decision: UnderwritingDecision,
    val reasonCodes: List<String>,
)

@Component
class UnderwritingRulesEngine {
    fun evaluate(
        creditScore: Int,
        dtiBps: Int,
    ): DecisionResult {
        val approved = creditScore >= 700 && dtiBps <= 3500

        return if (approved) {
            DecisionResult(
                decision = UnderwritingDecision.APPROVED,
                reasonCodes = listOf("CREDIT_OK", "DTI_OK"),
            )
        } else {
            val reasons = mutableListOf<String>()
            if (creditScore < 700) reasons.add("CREDIT_LOW")
            if (dtiBps > 3500) reasons.add("DTI_HIGH")
            DecisionResult(
                decision = UnderwritingDecision.REVIEW,
                reasonCodes = reasons.ifEmpty { listOf("MANUAL_REVIEW") },
            )
        }
    }
}
