package com.sofi.loans.notification.testing

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.web.bind.annotation.DeleteMapping
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController

data class KafkaPublishFailureModeRequest(
    val count: Int,
)

data class KafkaPublishFailureModeStatusResponse(
    val enabled: Boolean,
    val remainingFailures: Int,
)

@RestController
@RequestMapping("/internal/test/failure-modes/kafka-publish")
@ConditionalOnProperty(name = ["app.testing.failure-controls-enabled"], havingValue = "true")
class FailureModeController(
    private val kafkaPublishFailureSimulator: KafkaPublishFailureSimulator,
) {
    @GetMapping
    fun getStatus(): KafkaPublishFailureModeStatusResponse =
        KafkaPublishFailureModeStatusResponse(
            enabled = true,
            remainingFailures = kafkaPublishFailureSimulator.remaining(),
        )

    @PostMapping
    fun arm(
        @RequestBody request: KafkaPublishFailureModeRequest,
    ): KafkaPublishFailureModeStatusResponse {
        val remaining = kafkaPublishFailureSimulator.arm(request.count)
        return KafkaPublishFailureModeStatusResponse(
            enabled = true,
            remainingFailures = remaining,
        )
    }

    @DeleteMapping
    fun reset(): KafkaPublishFailureModeStatusResponse {
        val remaining = kafkaPublishFailureSimulator.reset()
        return KafkaPublishFailureModeStatusResponse(
            enabled = true,
            remainingFailures = remaining,
        )
    }
}
