package com.sofi.loans.notification.testing

import org.springframework.stereotype.Component
import java.util.concurrent.atomic.AtomicInteger

@Component
class KafkaPublishFailureSimulator {
    private val remainingFailures = AtomicInteger(0)

    fun arm(count: Int): Int {
        require(count > 0) { "count must be greater than zero" }
        remainingFailures.set(count)
        return remainingFailures.get()
    }

    fun maybeFail(operation: String) {
        while (true) {
            val current = remainingFailures.get()
            if (current <= 0) {
                return
            }
            if (remainingFailures.compareAndSet(current, current - 1)) {
                throw IllegalStateException(
                    "Simulated Kafka publish failure for $operation. Remaining failures: ${current - 1}",
                )
            }
        }
    }

    fun reset(): Int {
        remainingFailures.set(0)
        return remainingFailures.get()
    }

    fun remaining(): Int = remainingFailures.get()
}
