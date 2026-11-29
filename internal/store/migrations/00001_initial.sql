-- +goose Up
CREATE TABLE relay_state (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    identity TEXT NOT NULL DEFAULT '',
    cursor INTEGER NOT NULL DEFAULT 0,
    last_frame_at TEXT NOT NULL DEFAULT ''
);
INSERT INTO relay_state (singleton) VALUES (1);

CREATE TABLE labelers (
    did TEXT PRIMARY KEY,
    endpoint TEXT NOT NULL,
    source TEXT NOT NULL,
    enabled INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    last_upstream_seq INTEGER,
    declarations TEXT NOT NULL
);

CREATE TABLE label_events (
    id INTEGER PRIMARY KEY,
    sequence INTEGER NOT NULL,
    upstream_sequence INTEGER NOT NULL,
    batch_position INTEGER NOT NULL CHECK (batch_position >= 0),
    labeler_did TEXT NOT NULL CHECK (length(labeler_did) > 0),
    subject_uri TEXT NOT NULL CHECK (length(subject_uri) > 0),
    subject_cid TEXT NOT NULL,
    value TEXT NOT NULL,
    negated INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    expires_at TEXT,
    received_at TEXT NOT NULL,
    signature BLOB,
    UNIQUE (sequence, batch_position)
);
CREATE INDEX label_events_labeler_created
    ON label_events (labeler_did, created_at DESC, id DESC);

CREATE TABLE service_events (
    sequence INTEGER PRIMARY KEY,
    labeler_did TEXT NOT NULL,
    operation TEXT NOT NULL,
    collection TEXT NOT NULL,
    record BLOB,
    received_at TEXT NOT NULL
);

CREATE TABLE replay_gaps (
    id INTEGER PRIMARY KEY,
    from_sequence INTEGER NOT NULL,
    to_sequence INTEGER NOT NULL,
    reason TEXT NOT NULL,
    detected_at TEXT NOT NULL,
    UNIQUE (from_sequence, to_sequence, reason)
);

-- +goose Down
DROP TABLE replay_gaps;
DROP TABLE service_events;
DROP TABLE label_events;
DROP TABLE labelers;
DROP TABLE relay_state;
