CREATE TABLE loan_applications (
    id UUID PRIMARY KEY,
    member_id UUID NOT NULL,
    requested_amount_cents BIGINT NOT NULL,
    annual_income_cents BIGINT NOT NULL,
    credit_score INT NOT NULL,
    dti_bps INT NOT NULL,
    status VARCHAR(32) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL
);
