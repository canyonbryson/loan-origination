CREATE TABLE notifications (
    id UUID PRIMARY KEY,
    member_id UUID NOT NULL,
    application_id UUID NOT NULL,
    channel TEXT NOT NULL,
    template TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE UNIQUE INDEX ux_notifications_application_id
    ON notifications (application_id);

CREATE TABLE processed_events (
    event_id UUID PRIMARY KEY,
    consumer VARCHAR(100) NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL
);
