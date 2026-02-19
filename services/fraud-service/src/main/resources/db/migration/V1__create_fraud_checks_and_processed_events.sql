CREATE TABLE fraud_checks (
    application_id UUID PRIMARY KEY,
    result TEXT NOT NULL,
    risk_score INT NOT NULL,
    reason_codes JSONB NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE processed_events (
    event_id UUID PRIMARY KEY,
    consumer VARCHAR(100) NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL
);
