-- +goose Up
CREATE INDEX label_events_subject_created ON label_events(subject_uri, created_key DESC, id DESC);

CREATE TABLE labeled_posts (
    id INTEGER PRIMARY KEY,
    uri TEXT NOT NULL UNIQUE,
    author TEXT NOT NULL GENERATED ALWAYS AS (substr(uri, 6, instr(substr(uri, 6), '/') - 1)) STORED,
    cid TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL DEFAULT '',
    next_lookup INTEGER NOT NULL DEFAULT (unixepoch())
);
CREATE INDEX labeled_posts_lookup ON labeled_posts(next_lookup, id);
CREATE INDEX labeled_posts_author_created ON labeled_posts(author, created_at DESC, id DESC) WHERE created_at != '';

-- Both live and origin events reach this table. A rollback also rolls back the queue entry.
-- +goose StatementBegin
CREATE TRIGGER queue_labeled_post AFTER INSERT ON label_events
WHEN NEW.subject_uri GLOB 'at://did:*/*' AND substr(NEW.subject_uri, instr(substr(NEW.subject_uri, 6), '/') + 5) GLOB '/app.bsky.feed.post/?*'
BEGIN
    INSERT INTO labeled_posts(uri) VALUES (NEW.subject_uri) ON CONFLICT(uri) DO NOTHING;
END;
-- +goose StatementEnd

INSERT INTO labeled_posts(uri)
SELECT DISTINCT subject_uri FROM label_events
WHERE subject_uri GLOB 'at://did:*/*' AND substr(subject_uri, instr(substr(subject_uri, 6), '/') + 5) GLOB '/app.bsky.feed.post/?*';

-- +goose Down
DROP TRIGGER queue_labeled_post;
DROP TABLE labeled_posts;
DROP INDEX label_events_subject_created;
