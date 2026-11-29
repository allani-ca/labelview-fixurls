-- +goose Up
-- Compact label_events timestamps from 30-byte RFC 3339 TEXT strings into
-- integer seconds/nanoseconds (plus empty-by-default sub-nanosecond tail),
-- shrinking both table rows and the two time-ordered secondary indexes.

-- Drop old secondary indexes first so their pages return to the SQLite
-- freelist before copying label_events, and build unique/secondary indexes
-- after the sequential table copy so SQLite uses fast merge-sort index builds.
DROP TRIGGER IF EXISTS queue_labeled_record;
DROP INDEX IF EXISTS label_events_labeler_created;
DROP INDEX IF EXISTS label_events_subject_created;

CREATE TABLE label_events_v7 (
    id INTEGER PRIMARY KEY,
    sequence INTEGER,
    upstream_sequence INTEGER NOT NULL,
    batch_position INTEGER NOT NULL CHECK (batch_position >= 0),
    labeler_id INTEGER NOT NULL REFERENCES labeler_ids(id),
    subject_uri TEXT NOT NULL CHECK (length(subject_uri) > 0),
    subject_cid TEXT NOT NULL,
    value TEXT NOT NULL,
    negated INTEGER NOT NULL,
    created_sec INTEGER NOT NULL,
    created_nsec INTEGER NOT NULL DEFAULT 0,
    created_sub TEXT NOT NULL DEFAULT '',
    expires_sec INTEGER,
    expires_nsec INTEGER NOT NULL DEFAULT 0,
    received_sec INTEGER NOT NULL,
    received_nsec INTEGER NOT NULL DEFAULT 0,
    signature BLOB,
    raw_cbor BLOB,
    via INTEGER NOT NULL DEFAULT 0 CHECK (via IN (0, 1)),
    canonical_hash BLOB NOT NULL
);

INSERT INTO label_events_v7 (
    id, sequence, upstream_sequence, batch_position, labeler_id,
    subject_uri, subject_cid, value, negated,
    created_sec, created_nsec, created_sub,
    expires_sec, expires_nsec,
    received_sec, received_nsec,
    signature, raw_cbor, via, canonical_hash
)
SELECT
    id, sequence, upstream_sequence, batch_position, labeler_id,
    subject_uri, subject_cid, value, negated,
    CASE WHEN created_at != '' THEN unixepoch(substr(created_at, 1, 19)) ELSE 0 END,
    CASE
        WHEN substr(created_at, 20, 1) = '.'
        THEN CAST(substr(rtrim(substr(created_at, 21), 'Z') || '000000000', 1, 9) AS INTEGER)
        ELSE 0
    END,
    CASE
        WHEN instr(created_key, '.') > 0 AND length(created_key) - instr(created_key, '.') > 9
        THEN rtrim(substr(created_key, instr(created_key, '.') + 10), '0')
        ELSE ''
    END,
    CASE WHEN expires_at != '' THEN unixepoch(substr(expires_at, 1, 19)) ELSE NULL END,
    CASE
        WHEN expires_at != '' AND substr(expires_at, 20, 1) = '.'
        THEN CAST(substr(rtrim(substr(expires_at, 21), 'Z') || '000000000', 1, 9) AS INTEGER)
        ELSE 0
    END,
    CASE WHEN received_at != '' THEN unixepoch(substr(received_at, 1, 19)) ELSE 0 END,
    CASE
        WHEN substr(received_at, 20, 1) = '.'
        THEN CAST(substr(rtrim(substr(received_at, 21), 'Z') || '000000000', 1, 9) AS INTEGER)
        ELSE 0
    END,
    signature, raw_cbor, via, canonical_hash
FROM label_events;

DROP TABLE label_events;
ALTER TABLE label_events_v7 RENAME TO label_events;

CREATE UNIQUE INDEX label_events_canonical_hash
    ON label_events (canonical_hash);
CREATE UNIQUE INDEX label_events_sequence_batch
    ON label_events (sequence, batch_position);
CREATE INDEX label_events_labeler_created
    ON label_events (labeler_id, created_sec DESC, created_nsec DESC, created_sub DESC, id DESC);
CREATE INDEX label_events_subject_created
    ON label_events (subject_uri, created_sec DESC, created_nsec DESC, created_sub DESC, id DESC);

-- +goose StatementBegin
CREATE TRIGGER queue_labeled_record AFTER INSERT ON label_events
WHEN NEW.subject_uri GLOB 'at://did:*/*/*'
  AND instr(substr(NEW.subject_uri, 6), '/') > 1
  AND instr(substr(NEW.subject_uri, instr(substr(NEW.subject_uri, 6), '/') + 6), '/') > 1
  AND length(substr(NEW.subject_uri, instr(substr(NEW.subject_uri, 6), '/') + 6))
      > instr(substr(NEW.subject_uri, instr(substr(NEW.subject_uri, 6), '/') + 6), '/')
BEGIN
    INSERT INTO labeled_records (uri, latest_label_at, sort_key)
    VALUES (
        NEW.subject_uri,
        CASE
            WHEN NEW.created_nsec = 0 AND NEW.created_sub = '' THEN strftime('%Y-%m-%dT%H:%M:%S', NEW.created_sec, 'unixepoch')
            ELSE strftime('%Y-%m-%dT%H:%M:%S', NEW.created_sec, 'unixepoch') || '.' || rtrim(printf('%09d', NEW.created_nsec) || NEW.created_sub, '0')
        END,
        CASE
            WHEN NEW.created_nsec = 0 AND NEW.created_sub = '' THEN strftime('%Y-%m-%dT%H:%M:%S', NEW.created_sec, 'unixepoch')
            ELSE strftime('%Y-%m-%dT%H:%M:%S', NEW.created_sec, 'unixepoch') || '.' || rtrim(printf('%09d', NEW.created_nsec) || NEW.created_sub, '0')
        END
    )
    ON CONFLICT (uri) DO UPDATE SET
        latest_label_at = max(labeled_records.latest_label_at, excluded.latest_label_at),
        sort_key = CASE
            WHEN labeled_records.created_at != '' THEN labeled_records.created_at
            ELSE max(labeled_records.sort_key, excluded.latest_label_at)
        END;
END;
-- +goose StatementEnd

-- +goose Down
CREATE TABLE label_events_v6 (
    id INTEGER PRIMARY KEY,
    sequence INTEGER,
    upstream_sequence INTEGER NOT NULL,
    batch_position INTEGER NOT NULL CHECK (batch_position >= 0),
    labeler_id INTEGER NOT NULL REFERENCES labeler_ids(id),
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
    canonical_hash BLOB NOT NULL UNIQUE,
    UNIQUE (sequence, batch_position)
);

INSERT INTO label_events_v6 (
    id, sequence, upstream_sequence, batch_position, labeler_id,
    subject_uri, subject_cid, value, negated,
    created_at, created_key, expires_at, received_at,
    signature, raw_cbor, via, canonical_hash
)
SELECT
    id, sequence, upstream_sequence, batch_position, labeler_id,
    subject_uri, subject_cid, value, negated,
    strftime('%Y-%m-%dT%H:%M:%S', created_sec, 'unixepoch') || '.' || printf('%09d', created_nsec) || 'Z',
    CASE
        WHEN created_nsec = 0 AND created_sub = '' THEN strftime('%Y-%m-%dT%H:%M:%S', created_sec, 'unixepoch')
        ELSE strftime('%Y-%m-%dT%H:%M:%S', created_sec, 'unixepoch') || '.' || rtrim(printf('%09d', created_nsec) || created_sub, '0')
    END,
    CASE
        WHEN expires_sec IS NOT NULL THEN strftime('%Y-%m-%dT%H:%M:%S', expires_sec, 'unixepoch') || '.' || printf('%09d', expires_nsec) || 'Z'
        ELSE ''
    END,
    strftime('%Y-%m-%dT%H:%M:%S', received_sec, 'unixepoch') || '.' || printf('%09d', received_nsec) || 'Z',
    signature, raw_cbor, via, canonical_hash
FROM label_events;

DROP TRIGGER IF EXISTS queue_labeled_record;
DROP TABLE label_events;
ALTER TABLE label_events_v6 RENAME TO label_events;

CREATE INDEX label_events_labeler_created
    ON label_events (labeler_id, created_key DESC, id DESC);
CREATE INDEX label_events_subject_created
    ON label_events (subject_uri, created_key DESC, id DESC);

-- +goose StatementBegin
CREATE TRIGGER queue_labeled_record AFTER INSERT ON label_events
WHEN NEW.subject_uri GLOB 'at://did:*/*/*'
  AND instr(substr(NEW.subject_uri, 6), '/') > 1
  AND instr(substr(NEW.subject_uri, instr(substr(NEW.subject_uri, 6), '/') + 6), '/') > 1
  AND length(substr(NEW.subject_uri, instr(substr(NEW.subject_uri, 6), '/') + 6))
      > instr(substr(NEW.subject_uri, instr(substr(NEW.subject_uri, 6), '/') + 6), '/')
BEGIN
    INSERT INTO labeled_records (uri, latest_label_at, sort_key)
    VALUES (NEW.subject_uri, NEW.created_key, NEW.created_key)
    ON CONFLICT (uri) DO UPDATE SET
        latest_label_at = max(labeled_records.latest_label_at, excluded.latest_label_at),
        sort_key = CASE
            WHEN labeled_records.created_at != '' THEN labeled_records.created_at
            ELSE max(labeled_records.sort_key, excluded.latest_label_at)
        END;
END;
-- +goose StatementEnd
