-- +goose Up
-- Network-wide historical backfill from each labeler's own
-- com.atproto.label.subscribeLabels stream, beyond the hosted relay's
-- retention window.

-- Backfilled labels do not carry relay sequence numbers; make the relay
-- sequence nullable and mark which channel delivered each event.
CREATE TABLE label_events_next (
    id INTEGER PRIMARY KEY,
    sequence INTEGER,
    upstream_sequence INTEGER NOT NULL,
    batch_position INTEGER NOT NULL CHECK (batch_position >= 0),
    labeler_did TEXT NOT NULL CHECK (length(labeler_did) > 0),
    subject_uri TEXT NOT NULL CHECK (length(subject_uri) > 0),
    subject_cid TEXT NOT NULL,
    value TEXT NOT NULL,
    negated INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    created_key TEXT NOT NULL DEFAULT '',
    expires_at TEXT NOT NULL DEFAULT '',
    received_at TEXT NOT NULL,
    signature BLOB,
    raw_cbor BLOB,
    via INTEGER NOT NULL DEFAULT 0 CHECK (via IN (0, 1)),
    UNIQUE (sequence, batch_position)
);

-- Canonical identity of a label across channels: the origin DID plus the
-- label's own fields. The relay may re-batch and filter upstream messages,
-- so batch index, upstream sequence and signature presence are excluded on
-- purpose; a relay frame and an origin frame carrying the same label collide
-- here and only one row is kept.
CREATE UNIQUE INDEX label_events_canonical
    ON label_events_next (labeler_did, subject_uri, subject_cid, value,
        negated, created_at, expires_at);

INSERT INTO label_events_next (id, sequence, upstream_sequence, batch_position,
    labeler_did, subject_uri, subject_cid, value, negated, created_at, created_key,
    expires_at, received_at, signature, raw_cbor, via)
    SELECT id, sequence, upstream_sequence, batch_position, labeler_did, subject_uri,
        subject_cid, value, negated, created_at, created_key,
        coalesce(expires_at, ''), received_at, signature, raw_cbor, 0
    FROM label_events
    WHERE true
    ON CONFLICT (labeler_did, subject_uri, subject_cid, value, negated, created_at,
        expires_at) DO NOTHING;

DROP TABLE label_events;
ALTER TABLE label_events_next RENAME TO label_events;

CREATE INDEX label_events_labeler_created
    ON label_events (labeler_did, created_key DESC, id DESC);

-- Durable per-origin backfill progress and coverage. Sequence numbers are the
-- labeler's own subscribeLabels sequences and are never relay sequences.
CREATE TABLE origins (
    did TEXT PRIMARY KEY,
    endpoint TEXT NOT NULL DEFAULT '',
    endpoint_source TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'pending',
    cursor INTEGER NOT NULL DEFAULT 0,
    latest_seq INTEGER,
    earliest_seq INTEGER,
    labels_applied INTEGER NOT NULL DEFAULT 0,
    labels_duplicated INTEGER NOT NULL DEFAULT 0,
    rejected_messages INTEGER NOT NULL DEFAULT 0,
    last_event_at TEXT NOT NULL DEFAULT '',
    last_attempt_at TEXT NOT NULL DEFAULT '',
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT NOT NULL DEFAULT '',
    discovered_at TEXT NOT NULL,
    discovery_source TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL DEFAULT ''
);

-- +goose Down
DROP TABLE origins;
DELETE FROM label_events WHERE sequence IS NULL;
CREATE TABLE label_events_prev (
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
    created_key TEXT NOT NULL DEFAULT '',
    expires_at TEXT,
    received_at TEXT NOT NULL,
    signature BLOB,
    raw_cbor BLOB,
    UNIQUE (sequence, batch_position)
);
INSERT INTO label_events_prev (id, sequence, upstream_sequence, batch_position,
    labeler_did, subject_uri, subject_cid, value, negated, created_at, created_key,
    expires_at, received_at, signature, raw_cbor)
    SELECT id, sequence, upstream_sequence, batch_position, labeler_did, subject_uri,
        subject_cid, value, negated, created_at, created_key,
        nullif(expires_at, ''), received_at, signature, raw_cbor
    FROM label_events;
DROP TABLE label_events;
ALTER TABLE label_events_prev RENAME TO label_events;
CREATE INDEX label_events_labeler_created
    ON label_events (labeler_did, created_key DESC, id DESC);
