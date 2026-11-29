-- +goose Up
-- Compact label_events storage and indexes:
-- 1. Intern labeler DIDs into labeler_ids (2-byte integer vs 32-byte text in
--    every row and in label_events_labeler_created).
-- 2. Replace the 7-column text UNIQUE index label_events_canonical with a
--    16-byte canonical_hash BLOB UNIQUE index.
-- 3. Trim redundant trailing fractional zeros from created_key (and normalize
--    labeled_posts.created_at without a trailing 'Z' so lexicographic order
--    matches chronological order at arbitrary fractional precision).

CREATE TABLE labeler_ids (
    id INTEGER PRIMARY KEY,
    did TEXT NOT NULL UNIQUE
);

INSERT INTO labeler_ids (did)
SELECT DISTINCT labeler_did FROM label_events;

CREATE TABLE label_events_compact (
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

INSERT INTO label_events_compact (
    id, sequence, upstream_sequence, batch_position, labeler_id,
    subject_uri, subject_cid, value, negated, created_at, created_key,
    expires_at, received_at, signature, raw_cbor, via, canonical_hash
)
SELECT
    e.id, e.sequence, e.upstream_sequence, e.batch_position, l.id,
    e.subject_uri, e.subject_cid, e.value, e.negated, e.created_at,
    CASE
        WHEN instr(e.created_key, '.') > 0 THEN rtrim(rtrim(e.created_key, '0'), '.')
        ELSE e.created_key
    END,
    e.expires_at, e.received_at, e.signature, e.raw_cbor, e.via,
    labelview_canonical_hash(
        e.labeler_did, e.subject_uri, e.subject_cid, e.value,
        e.negated, e.created_at, e.expires_at
    )
FROM label_events e
JOIN labeler_ids l ON l.did = e.labeler_did
WHERE true
ON CONFLICT (canonical_hash) DO NOTHING;

DROP TRIGGER IF EXISTS queue_labeled_post;
DROP TABLE label_events;
ALTER TABLE label_events_compact RENAME TO label_events;

CREATE INDEX label_events_labeler_created
    ON label_events (labeler_id, created_key DESC, id DESC);
CREATE INDEX label_events_subject_created
    ON label_events (subject_uri, created_key DESC, id DESC);

-- +goose StatementBegin
CREATE TRIGGER queue_labeled_post AFTER INSERT ON label_events
WHEN NEW.subject_uri GLOB 'at://did:*/*' AND substr(NEW.subject_uri, instr(substr(NEW.subject_uri, 6), '/') + 5) GLOB '/app.bsky.feed.post/?*'
BEGIN
    INSERT INTO labeled_posts(uri) VALUES (NEW.subject_uri) ON CONFLICT(uri) DO NOTHING;
END;
-- +goose StatementEnd

UPDATE labeled_posts
SET created_at = CASE
    WHEN instr(rtrim(created_at, 'Z'), '.') > 0 THEN rtrim(rtrim(rtrim(created_at, 'Z'), '0'), '.')
    ELSE rtrim(created_at, 'Z')
END
WHERE created_at != '';

-- +goose Down
CREATE TABLE label_events_prev (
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

CREATE UNIQUE INDEX label_events_canonical
    ON label_events_prev (labeler_did, subject_uri, subject_cid, value,
        negated, created_at, expires_at);

INSERT INTO label_events_prev (
    id, sequence, upstream_sequence, batch_position, labeler_did,
    subject_uri, subject_cid, value, negated, created_at, created_key,
    expires_at, received_at, signature, raw_cbor, via
)
SELECT
    e.id, e.sequence, e.upstream_sequence, e.batch_position, l.did,
    e.subject_uri, e.subject_cid, e.value, e.negated, e.created_at,
    e.created_key, e.expires_at, e.received_at, e.signature, e.raw_cbor, e.via
FROM label_events e
JOIN labeler_ids l ON l.id = e.labeler_id;

DROP TRIGGER IF EXISTS queue_labeled_post;
DROP TABLE label_events;
ALTER TABLE label_events_prev RENAME TO label_events;
DROP TABLE labeler_ids;

CREATE INDEX label_events_labeler_created
    ON label_events (labeler_did, created_key DESC, id DESC);
CREATE INDEX label_events_subject_created
    ON label_events (subject_uri, created_key DESC, id DESC);

-- +goose StatementBegin
CREATE TRIGGER queue_labeled_post AFTER INSERT ON label_events
WHEN NEW.subject_uri GLOB 'at://did:*/*' AND substr(NEW.subject_uri, instr(substr(NEW.subject_uri, 6), '/') + 5) GLOB '/app.bsky.feed.post/?*'
BEGIN
    INSERT INTO labeled_posts(uri) VALUES (NEW.subject_uri) ON CONFLICT(uri) DO NOTHING;
END;
-- +goose StatementEnd
