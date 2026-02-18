package com.sofi.loans.underwriting.service

import com.sofi.loans.underwriting.domain.UnderwritingDecision
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class UnderwritingRulesEngineTest {
    private val rulesEngine = UnderwritingRulesEngine()

    @Test
    fun `returns approved when credit and dti are within thresholds`() {
        val result = rulesEngine.evaluate(creditScore = 700, dtiBps = 3500)

        assertEquals(UnderwritingDecision.APPROVED, result.decision)
        assertEquals(listOf("CREDIT_OK", "DTI_OK"), result.reasonCodes)
    }

    @Test
    fun `returns review when either threshold fails`() {
        val result = rulesEngine.evaluate(creditScore = 650, dtiBps = 4200)

        assertEquals(UnderwritingDecision.REVIEW, result.decision)
        assertEquals(listOf("CREDIT_LOW", "DTI_HIGH"), result.reasonCodes)
    }
}
