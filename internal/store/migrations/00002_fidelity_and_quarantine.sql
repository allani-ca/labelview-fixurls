-- +goose Up
-- Exact event fidelity: keep the original CBOR encoding of each label as the
-- relay delivered it, plus a sortable creation key that preserves order for
-- fractional seconds beyond nanosecond precision (which time.Time truncates).

ALTER TABLE label_events ADD COLUMN raw_cbor BLOB;
ALTER TABLE label_events ADD COLUMN created_key TEXT NOT NULL DEFAULT '';

-- Backfill from the fixed-width nanosecond timestamps stored by v1: drop the
-- trailing zone marker and right-pad the 9 fraction digits to the 30 digits
-- new keys use, so upgraded and fresh rows order together.
UPDATE label_events
    SET created_key = replace(created_at, 'Z', '') || '000000000000000000000'
    WHERE created_key = '';

DROP INDEX label_events_labeler_created;
CREATE INDEX label_events_labeler_created
    ON label_events (labeler_did, created_key DESC, id DESC);

-- Relay frames whose content failed deterministic validation, kept verbatim.
CREATE TABLE quarantined_frames (
    sequence INTEGER PRIMARY KEY,
    reason TEXT NOT NULL,
    raw BLOB NOT NULL,
    received_at TEXT NOT NULL
);

-- DIDs an authoritative registry snapshot removed. Stream declarations for a
-- delisted DID cannot resurrect its row; a later snapshot that re-lists the
-- DID deletes the tombstone.
CREATE TABLE delisted_labelers (
    did TEXT PRIMARY KEY,
    delisted_at TEXT NOT NULL
);

-- Registry entries that could not be converted, kept verbatim for audit.
CREATE TABLE rejected_registry_entries (
    id INTEGER PRIMARY KEY,
    did TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL,
    raw BLOB NOT NULL,
    detected_at TEXT NOT NULL,
    UNIQUE (raw)
);

-- +goose Down
DROP TABLE rejected_registry_entries;
DROP TABLE delisted_labelers;
DROP TABLE quarantined_frames;
DROP INDEX label_events_labeler_created;
CREATE INDEX label_events_labeler_created
    ON label_events (labeler_did, created_at DESC, id DESC);
ALTER TABLE label_events DROP COLUMN created_key;
ALTER TABLE label_events DROP COLUMN raw_cbor;
