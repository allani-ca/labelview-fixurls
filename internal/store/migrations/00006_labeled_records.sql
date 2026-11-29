-- +goose Up
-- Generalize labeled_posts into labeled_records across all AT Protocol
-- lexicons, tracking latest_label_at and deleted status for zero-lag queries.

CREATE TABLE labeled_records (
    id INTEGER PRIMARY KEY,
    uri TEXT NOT NULL UNIQUE,
    repo TEXT NOT NULL GENERATED ALWAYS AS (substr(uri, 6, instr(substr(uri, 6), '/') - 1)) STORED,
    collection TEXT NOT NULL GENERATED ALWAYS AS (
        substr(
            substr(uri, instr(substr(uri, 6), '/') + 6),
            1,
            instr(substr(uri, instr(substr(uri, 6), '/') + 6), '/') - 1
        )
    ) STORED,
    cid TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL DEFAULT '',
    latest_label_at TEXT NOT NULL DEFAULT '',
    sort_key TEXT NOT NULL DEFAULT '',
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
    next_lookup INTEGER NOT NULL DEFAULT (unixepoch())
);

-- Preserve already-resolved post metadata from labeled_posts.
INSERT INTO labeled_records (
    id, uri, cid, created_at, latest_label_at, sort_key, deleted, next_lookup
)
SELECT
    p.id,
    p.uri,
    p.cid,
    p.created_at,
    coalesce((SELECT max(e.created_key) FROM label_events e WHERE e.subject_uri = p.uri), ''),
    CASE
        WHEN p.created_at != '' THEN p.created_at
        ELSE coalesce((SELECT max(e.created_key) FROM label_events e WHERE e.subject_uri = p.uri), '')
    END,
    0,
    p.next_lookup
FROM labeled_posts p;

-- Backfill all other DID-addressed AT-URIs across every collection already
-- present in label_events.
INSERT INTO labeled_records (uri, latest_label_at, sort_key)
SELECT
    e.subject_uri,
    max(e.created_key),
    max(e.created_key)
FROM label_events e
WHERE e.subject_uri GLOB 'at://did:*/*/*'
  AND instr(substr(e.subject_uri, 6), '/') > 1
  AND instr(substr(e.subject_uri, instr(substr(e.subject_uri, 6), '/') + 6), '/') > 1
  AND length(substr(e.subject_uri, instr(substr(e.subject_uri, 6), '/') + 6))
      > instr(substr(e.subject_uri, instr(substr(e.subject_uri, 6), '/') + 6), '/')
GROUP BY e.subject_uri
ON CONFLICT (uri) DO UPDATE SET
    latest_label_at = max(labeled_records.latest_label_at, excluded.latest_label_at),
    sort_key = CASE
        WHEN labeled_records.created_at != '' THEN labeled_records.created_at
        ELSE max(labeled_records.sort_key, excluded.latest_label_at)
    END;

DROP TRIGGER IF EXISTS queue_labeled_post;
DROP TABLE labeled_posts;

CREATE INDEX labeled_records_lookup
    ON labeled_records (next_lookup, id);
CREATE INDEX labeled_records_repo_sort
    ON labeled_records (repo, deleted, sort_key DESC, id DESC);
CREATE INDEX labeled_records_repo_collection_sort
    ON labeled_records (repo, collection, deleted, sort_key DESC, id DESC);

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

-- +goose Down
DROP TRIGGER IF EXISTS queue_labeled_record;

CREATE TABLE labeled_posts (
    id INTEGER PRIMARY KEY,
    uri TEXT NOT NULL UNIQUE,
    author TEXT NOT NULL GENERATED ALWAYS AS (substr(uri, 6, instr(substr(uri, 6), '/') - 1)) STORED,
    cid TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL DEFAULT '',
    next_lookup INTEGER NOT NULL DEFAULT (unixepoch())
);

INSERT INTO labeled_posts (id, uri, cid, created_at, next_lookup)
SELECT id, uri, cid, created_at, next_lookup
FROM labeled_records
WHERE collection = 'app.bsky.feed.post';

DROP TABLE labeled_records;

CREATE INDEX labeled_posts_lookup ON labeled_posts(next_lookup, id);
CREATE INDEX labeled_posts_author_created ON labeled_posts(author, created_at DESC, id DESC) WHERE created_at != '';

-- +goose StatementBegin
CREATE TRIGGER queue_labeled_post AFTER INSERT ON label_events
WHEN NEW.subject_uri GLOB 'at://did:*/*' AND substr(NEW.subject_uri, instr(substr(NEW.subject_uri, 6), '/') + 5) GLOB '/app.bsky.feed.post/?*'
BEGIN
    INSERT INTO labeled_posts(uri) VALUES (NEW.subject_uri) ON CONFLICT(uri) DO NOTHING;
END;
-- +goose StatementEnd
