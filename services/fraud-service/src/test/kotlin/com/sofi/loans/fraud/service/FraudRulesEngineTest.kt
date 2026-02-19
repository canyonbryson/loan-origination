package com.sofi.loans.fraud.service

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class FraudRulesEngineTest {
    private val rulesEngine = FraudRulesEngine()

    @Test
    fun `returns fail when credit score is below threshold`() {
        val result =
            rulesEngine.evaluate(
                requestedAmountCents = 2_000_000,
                creditScore = 549,
                dtiBps = 3000,
            )

        assertEquals("FAIL", result.result)
        assertEquals(900, result.riskScore)
        assertEquals(listOf("LOW_CREDIT_SCORE"), result.reasonCodes)
    }

    @Test
    fun `returns review when amount and dti are high`() {
        val result =
            rulesEngine.evaluate(
                requestedAmountCents = 1_000_001,
                creditScore = 700,
                dtiBps = 4001,
            )

        assertEquals("REVIEW", result.result)
        assertEquals(650, result.riskScore)
        assertEquals(listOf("HIGH_AMOUNT", "HIGH_DTI"), result.reasonCodes)
    }

    @Test
    fun `returns pass when no rule flags risk`() {
        val result =
            rulesEngine.evaluate(
                requestedAmountCents = 500_000,
                creditScore = 700,
                dtiBps = 3000,
            )

        assertEquals("PASS", result.result)
        assertEquals(200, result.riskScore)
        assertEquals(listOf("RULES_CLEAR"), result.reasonCodes)
    }
}
