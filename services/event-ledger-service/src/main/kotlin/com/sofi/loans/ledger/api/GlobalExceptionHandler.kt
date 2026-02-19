package com.sofi.loans.ledger.api

import com.sofi.loans.ledger.service.ReplayFailedException
import com.sofi.loans.ledger.service.ReplayApplicationNotFoundException
import jakarta.validation.ConstraintViolationException
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.MethodArgumentNotValidException
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.RestControllerAdvice
import java.time.Instant

data class ErrorResponse(
    val timestamp: Instant,
    val status: Int,
    val error: String,
    val message: String,
)

@RestControllerAdvice
class GlobalExceptionHandler {
    @ExceptionHandler(IllegalArgumentException::class)
    fun handleIllegalArgument(ex: IllegalArgumentException): ResponseEntity<ErrorResponse> =
        buildError(HttpStatus.BAD_REQUEST, ex.message ?: "Invalid request")

    @ExceptionHandler(MethodArgumentNotValidException::class)
    fun handleValidation(ex: MethodArgumentNotValidException): ResponseEntity<ErrorResponse> {
        val message = ex.bindingResult.fieldErrors.joinToString(", ") { "${it.field} ${it.defaultMessage}" }
        return buildError(HttpStatus.BAD_REQUEST, message.ifBlank { "Validation error" })
    }

    @ExceptionHandler(ConstraintViolationException::class)
    fun handleConstraintViolation(ex: ConstraintViolationException): ResponseEntity<ErrorResponse> =
        buildError(HttpStatus.BAD_REQUEST, ex.message ?: "Validation error")

    @ExceptionHandler(ReplayFailedException::class)
    fun handleReplayFailure(ex: ReplayFailedException): ResponseEntity<ErrorResponse> =
        buildError(HttpStatus.INTERNAL_SERVER_ERROR, ex.message)

    @ExceptionHandler(ReplayApplicationNotFoundException::class)
    fun handleReplayApplicationNotFound(ex: ReplayApplicationNotFoundException): ResponseEntity<ErrorResponse> =
        buildError(HttpStatus.NOT_FOUND, ex.message)

    private fun buildError(
        status: HttpStatus,
        message: String,
    ): ResponseEntity<ErrorResponse> =
        ResponseEntity.status(status).body(
            ErrorResponse(
                timestamp = Instant.now(),
                status = status.value(),
                error = status.reasonPhrase,
                message = message,
            ),
        )
}
