-- +goose Up
-- Index non-profile record label applications by (labeler, value, created)
-- so getLabelTargets can page active record targets across all AT Protocol
-- collections in O(log N + limit). Per-version newer-event checks reuse the
-- existing label_events_subject_created index.
CREATE INDEX label_events_record_applications
    ON label_events (labeler_id, value, created_sec DESC, created_nsec DESC, created_sub DESC, id DESC)
    WHERE negated = 0
      AND subject_uri GLOB 'at://*/*/*'
      AND subject_uri NOT GLOB 'at://*/app.bsky.actor.profile/self';

-- +goose Down
DROP INDEX IF EXISTS label_events_record_applications;
