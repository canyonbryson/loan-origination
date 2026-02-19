package com.sofi.loans.notification.service

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test

class NotificationPolicyTest {
    private val policy = NotificationPolicy()

    @Test
    fun `approved decision maps to sent approved template`() {
        val plan = policy.evaluate("APPROVED")

        assertEquals("LOAN_APPROVED", plan.template)
        assertEquals("SENT", plan.status)
    }

    @Test
    fun `declined decision maps to sent declined template`() {
        val plan = policy.evaluate("DECLINED")

        assertEquals("LOAN_DECLINED", plan.template)
        assertEquals("SENT", plan.status)
    }

    @Test
    fun `review decision maps to failed review template`() {
        val plan = policy.evaluate("REVIEW")

        assertEquals("LOAN_REVIEW", plan.template)
        assertEquals("FAILED", plan.status)
    }

    @Test
    fun `unknown decision throws`() {
        assertThrows(IllegalArgumentException::class.java) {
            policy.evaluate("UNKNOWN")
        }
    }
}
