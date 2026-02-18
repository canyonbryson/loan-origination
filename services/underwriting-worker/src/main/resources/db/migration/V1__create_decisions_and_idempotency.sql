CREATE TABLE loan_decisions (
    id UUID PRIMARY KEY,
    application_id UUID NOT NULL UNIQUE,
    decision VARCHAR(32) NOT NULL,
    reason_codes JSONB NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE processed_events (
    event_id UUID PRIMARY KEY,
    consumer VARCHAR(100) NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL
);
