package com.sofi.loans.origination.api

import com.sofi.loans.origination.application.ApplicationService
import jakarta.validation.Valid
import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.ResponseStatus
import org.springframework.web.bind.annotation.RestController
import java.util.UUID

@RestController
@RequestMapping("/applications")
class ApplicationController(
    private val applicationService: ApplicationService,
) {
    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    fun createApplication(
        @Valid @RequestBody request: CreateApplicationRequest,
    ): CreateApplicationResponse = applicationService.createApplication(request)

    @GetMapping("/{applicationId}")
    fun getApplication(
        @PathVariable applicationId: UUID,
    ): LoanApplicationResponse = applicationService.getApplication(applicationId)
}
