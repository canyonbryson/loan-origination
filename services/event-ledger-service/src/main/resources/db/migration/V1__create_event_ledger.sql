CREATE TABLE event_ledger (
    id UUID PRIMARY KEY,
    topic TEXT NOT NULL,
    "partition" INT NOT NULL,
    "offset" BIGINT NOT NULL,
    record_key TEXT NULL,
    event_type TEXT NOT NULL,
    event_id UUID NOT NULL,
    application_id UUID NULL,
    occurred_at TIMESTAMP WITH TIME ZONE NOT NULL,
    payload JSONB NOT NULL,
    ingested_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE UNIQUE INDEX ux_event_ledger_topic_partition_offset
    ON event_ledger (topic, "partition", "offset");

CREATE INDEX ix_event_ledger_occurred_topic_partition_offset
    ON event_ledger (occurred_at, topic, "partition", "offset");

CREATE INDEX ix_event_ledger_application_id
    ON event_ledger (application_id);
