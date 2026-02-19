CREATE TABLE dead_letter_events (
    id UUID PRIMARY KEY,
    original_topic TEXT NOT NULL,
    dlt_topic TEXT NOT NULL,
    record_key TEXT NULL,
    payload TEXT NOT NULL,
    error_message TEXT NULL,
    partition INT NOT NULL,
    "offset" BIGINT NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE UNIQUE INDEX ux_dead_letter_events_topic_partition_offset
    ON dead_letter_events (dlt_topic, partition, "offset");
