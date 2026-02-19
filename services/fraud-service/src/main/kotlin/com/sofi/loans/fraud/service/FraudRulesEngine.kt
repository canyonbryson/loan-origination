package com.sofi.loans.fraud.service

import org.springframework.stereotype.Component

@Component
class FraudRulesEngine {
    fun evaluate(
        requestedAmountCents: Long,
        creditScore: Int,
        dtiBps: Int,
    ): FraudEvaluationResult =
        when {
            creditScore < 550 ->
                FraudEvaluationResult(
                    result = "FAIL",
                    riskScore = 900,
                    reasonCodes = listOf("LOW_CREDIT_SCORE"),
                )

            requestedAmountCents > 1_000_000 && dtiBps > 4000 ->
                FraudEvaluationResult(
                    result = "REVIEW",
                    riskScore = 650,
                    reasonCodes = listOf("HIGH_AMOUNT", "HIGH_DTI"),
                )

            else ->
                FraudEvaluationResult(
                    result = "PASS",
                    riskScore = 200,
                    reasonCodes = listOf("RULES_CLEAR"),
                )
        }
}

data class FraudEvaluationResult(
    val result: String,
    val riskScore: Int,
    val reasonCodes: List<String>,
)
