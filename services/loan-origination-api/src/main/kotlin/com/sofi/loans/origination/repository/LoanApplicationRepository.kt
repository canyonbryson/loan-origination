package com.sofi.loans.origination.repository

import com.sofi.loans.origination.domain.LoanApplicationEntity
import org.springframework.data.jpa.repository.JpaRepository
import java.util.UUID

interface LoanApplicationRepository : JpaRepository<LoanApplicationEntity, UUID>
