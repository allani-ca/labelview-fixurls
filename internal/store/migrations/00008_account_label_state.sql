-- +goose Up
-- Materialize per-(labeler, value, account) label state across both direct DID
-- targets (did:*) and Bluesky profile records (at://did:*/app.bsky.actor.profile/self),
-- resolving removals and expirations per target before combining them.

CREATE TABLE account_label_state (
    id INTEGER PRIMARY KEY,
    labeler_id INTEGER NOT NULL REFERENCES labeler_ids(id),
    value TEXT NOT NULL,
    account_did TEXT NOT NULL,

    -- Latest event targeting account_did directly (did_event_id = 0 if absent).
    did_sec INTEGER NOT NULL DEFAULT 0,
    did_nsec INTEGER NOT NULL DEFAULT 0,
    did_sub TEXT NOT NULL DEFAULT '',
    did_upstream_seq INTEGER NOT NULL DEFAULT 0,
    did_batch_pos INTEGER NOT NULL DEFAULT 0,
    did_event_id INTEGER NOT NULL DEFAULT 0,
    -- NULL => absent or negated; 9223372036854775807 => permanently active;
    -- otherwise Unix timestamp when this target's label expires.
    did_until_sec INTEGER,
    did_until_nsec INTEGER NOT NULL DEFAULT 0,

    -- Latest event targeting at://<account_did>/app.bsky.actor.profile/self
    -- (profile_event_id = 0 if absent).
    profile_sec INTEGER NOT NULL DEFAULT 0,
    profile_nsec INTEGER NOT NULL DEFAULT 0,
    profile_sub TEXT NOT NULL DEFAULT '',
    profile_upstream_seq INTEGER NOT NULL DEFAULT 0,
    profile_batch_pos INTEGER NOT NULL DEFAULT 0,
    profile_event_id INTEGER NOT NULL DEFAULT 0,
    profile_until_sec INTEGER,
    profile_until_nsec INTEGER NOT NULL DEFAULT 0,

    -- Combined ordering key: max(did_*, profile_*) across present targets.
    latest_sec INTEGER NOT NULL,
    latest_nsec INTEGER NOT NULL DEFAULT 0,
    latest_sub TEXT NOT NULL DEFAULT '',

    -- Combined active window: max(did_until, profile_until) ignoring NULLs.
    active_until_sec INTEGER,
    active_until_nsec INTEGER NOT NULL DEFAULT 0,

    UNIQUE (labeler_id, value, account_did)
);

-- Pass 1: Backfill direct DID targets (did:* without path separators).
INSERT INTO account_label_state (
    labeler_id, value, account_did,
    did_sec, did_nsec, did_sub, did_upstream_seq, did_batch_pos, did_event_id,
    did_until_sec, did_until_nsec,
    latest_sec, latest_nsec, latest_sub,
    active_until_sec, active_until_nsec
)
SELECT
    labeler_id,
    value,
    subject_uri,
    created_sec,
    created_nsec,
    created_sub,
    upstream_sequence,
    batch_position,
    id,
    CASE
        WHEN negated != 0 THEN NULL
        WHEN expires_sec IS NULL THEN 9223372036854775807
        ELSE expires_sec
    END,
    CASE
        WHEN negated = 0 AND expires_sec IS NOT NULL THEN expires_nsec
        ELSE 0
    END,
    created_sec,
    created_nsec,
    created_sub,
    CASE
        WHEN negated != 0 THEN NULL
        WHEN expires_sec IS NULL THEN 9223372036854775807
        ELSE expires_sec
    END,
    CASE
        WHEN negated = 0 AND expires_sec IS NOT NULL THEN expires_nsec
        ELSE 0
    END
FROM label_events
WHERE subject_uri GLOB 'did:?*:?*'
  AND instr(subject_uri, '/') = 0
ON CONFLICT (labeler_id, value, account_did) DO UPDATE SET
    did_sec = excluded.did_sec,
    did_nsec = excluded.did_nsec,
    did_sub = excluded.did_sub,
    did_upstream_seq = excluded.did_upstream_seq,
    did_batch_pos = excluded.did_batch_pos,
    did_event_id = excluded.did_event_id,
    did_until_sec = excluded.did_until_sec,
    did_until_nsec = excluded.did_until_nsec,
    latest_sec = excluded.did_sec,
    latest_nsec = excluded.did_nsec,
    latest_sub = excluded.did_sub,
    active_until_sec = excluded.did_until_sec,
    active_until_nsec = excluded.did_until_nsec
WHERE account_label_state.did_event_id = 0
   OR (excluded.did_sec, excluded.did_nsec, excluded.did_sub, excluded.did_upstream_seq, excluded.did_batch_pos, excluded.did_event_id)
    > (account_label_state.did_sec, account_label_state.did_nsec, account_label_state.did_sub, account_label_state.did_upstream_seq, account_label_state.did_batch_pos, account_label_state.did_event_id);

-- Pass 2: Backfill Bluesky profile targets (at://<did>/app.bsky.actor.profile/self).
-- Prefix 'at://' (5 bytes) + suffix '/app.bsky.actor.profile/self' (28 bytes) = 33 bytes.
INSERT INTO account_label_state (
    labeler_id, value, account_did,
    profile_sec, profile_nsec, profile_sub, profile_upstream_seq, profile_batch_pos, profile_event_id,
    profile_until_sec, profile_until_nsec,
    latest_sec, latest_nsec, latest_sub,
    active_until_sec, active_until_nsec
)
SELECT
    labeler_id,
    value,
    substr(subject_uri, 6, length(subject_uri) - 33),
    created_sec,
    created_nsec,
    created_sub,
    upstream_sequence,
    batch_position,
    id,
    CASE
        WHEN negated != 0 THEN NULL
        WHEN expires_sec IS NULL THEN 9223372036854775807
        ELSE expires_sec
    END,
    CASE
        WHEN negated = 0 AND expires_sec IS NOT NULL THEN expires_nsec
        ELSE 0
    END,
    created_sec,
    created_nsec,
    created_sub,
    CASE
        WHEN negated != 0 THEN NULL
        WHEN expires_sec IS NULL THEN 9223372036854775807
        ELSE expires_sec
    END,
    CASE
        WHEN negated = 0 AND expires_sec IS NOT NULL THEN expires_nsec
        ELSE 0
    END
FROM label_events
WHERE subject_uri GLOB 'at://did:?*:?*/app.bsky.actor.profile/self'
  AND length(subject_uri) > 37
  AND substr(subject_uri, length(subject_uri) - 27) = '/app.bsky.actor.profile/self'
  AND instr(substr(subject_uri, 6, length(subject_uri) - 33), '/') = 0
ON CONFLICT (labeler_id, value, account_did) DO UPDATE SET
    profile_sec = excluded.profile_sec,
    profile_nsec = excluded.profile_nsec,
    profile_sub = excluded.profile_sub,
    profile_upstream_seq = excluded.profile_upstream_seq,
    profile_batch_pos = excluded.profile_batch_pos,
    profile_event_id = excluded.profile_event_id,
    profile_until_sec = excluded.profile_until_sec,
    profile_until_nsec = excluded.profile_until_nsec,
    latest_sec = CASE
        WHEN account_label_state.did_event_id = 0
          OR (excluded.profile_sec, excluded.profile_nsec, excluded.profile_sub)
          >= (account_label_state.did_sec, account_label_state.did_nsec, account_label_state.did_sub)
        THEN excluded.profile_sec
        ELSE account_label_state.did_sec
    END,
    latest_nsec = CASE
        WHEN account_label_state.did_event_id = 0
          OR (excluded.profile_sec, excluded.profile_nsec, excluded.profile_sub)
          >= (account_label_state.did_sec, account_label_state.did_nsec, account_label_state.did_sub)
        THEN excluded.profile_nsec
        ELSE account_label_state.did_nsec
    END,
    latest_sub = CASE
        WHEN account_label_state.did_event_id = 0
          OR (excluded.profile_sec, excluded.profile_nsec, excluded.profile_sub)
          >= (account_label_state.did_sec, account_label_state.did_nsec, account_label_state.did_sub)
        THEN excluded.profile_sub
        ELSE account_label_state.did_sub
    END,
    active_until_sec = CASE
        WHEN excluded.profile_until_sec IS NULL THEN account_label_state.did_until_sec
        WHEN account_label_state.did_until_sec IS NULL THEN excluded.profile_until_sec
        WHEN (excluded.profile_until_sec, excluded.profile_until_nsec)
          >= (account_label_state.did_until_sec, account_label_state.did_until_nsec)
        THEN excluded.profile_until_sec
        ELSE account_label_state.did_until_sec
    END,
    active_until_nsec = CASE
        WHEN excluded.profile_until_sec IS NULL THEN account_label_state.did_until_nsec
        WHEN account_label_state.did_until_sec IS NULL THEN excluded.profile_until_nsec
        WHEN (excluded.profile_until_sec, excluded.profile_until_nsec)
          >= (account_label_state.did_until_sec, account_label_state.did_until_nsec)
        THEN excluded.profile_until_nsec
        ELSE account_label_state.did_until_nsec
    END
WHERE account_label_state.profile_event_id = 0
   OR (excluded.profile_sec, excluded.profile_nsec, excluded.profile_sub, excluded.profile_upstream_seq, excluded.profile_batch_pos, excluded.profile_event_id)
    > (account_label_state.profile_sec, account_label_state.profile_nsec, account_label_state.profile_sub, account_label_state.profile_upstream_seq, account_label_state.profile_batch_pos, account_label_state.profile_event_id);

CREATE INDEX account_label_state_ever
    ON account_label_state (labeler_id, value, latest_sec DESC, latest_nsec DESC, latest_sub DESC, id DESC);
CREATE INDEX account_label_state_active
    ON account_label_state (labeler_id, value, latest_sec DESC, latest_nsec DESC, latest_sub DESC, id DESC)
    WHERE active_until_sec IS NOT NULL;

-- +goose StatementBegin
CREATE TRIGGER account_label_state_on_did AFTER INSERT ON label_events
WHEN NEW.subject_uri GLOB 'did:?*:?*'
  AND instr(NEW.subject_uri, '/') = 0
BEGIN
    INSERT INTO account_label_state (
        labeler_id, value, account_did,
        did_sec, did_nsec, did_sub, did_upstream_seq, did_batch_pos, did_event_id,
        did_until_sec, did_until_nsec,
        latest_sec, latest_nsec, latest_sub,
        active_until_sec, active_until_nsec
    ) VALUES (
        NEW.labeler_id,
        NEW.value,
        NEW.subject_uri,
        NEW.created_sec,
        NEW.created_nsec,
        NEW.created_sub,
        NEW.upstream_sequence,
        NEW.batch_position,
        NEW.id,
        CASE
            WHEN NEW.negated != 0 THEN NULL
            WHEN NEW.expires_sec IS NULL THEN 9223372036854775807
            ELSE NEW.expires_sec
        END,
        CASE
            WHEN NEW.negated = 0 AND NEW.expires_sec IS NOT NULL THEN NEW.expires_nsec
            ELSE 0
        END,
        NEW.created_sec,
        NEW.created_nsec,
        NEW.created_sub,
        CASE
            WHEN NEW.negated != 0 THEN NULL
            WHEN NEW.expires_sec IS NULL THEN 9223372036854775807
            ELSE NEW.expires_sec
        END,
        CASE
            WHEN NEW.negated = 0 AND NEW.expires_sec IS NOT NULL THEN NEW.expires_nsec
            ELSE 0
        END
    )
    ON CONFLICT (labeler_id, value, account_did) DO UPDATE SET
        did_sec = excluded.did_sec,
        did_nsec = excluded.did_nsec,
        did_sub = excluded.did_sub,
        did_upstream_seq = excluded.did_upstream_seq,
        did_batch_pos = excluded.did_batch_pos,
        did_event_id = excluded.did_event_id,
        did_until_sec = excluded.did_until_sec,
        did_until_nsec = excluded.did_until_nsec,
        latest_sec = CASE
            WHEN account_label_state.profile_event_id = 0
              OR (excluded.did_sec, excluded.did_nsec, excluded.did_sub)
              >= (account_label_state.profile_sec, account_label_state.profile_nsec, account_label_state.profile_sub)
            THEN excluded.did_sec
            ELSE account_label_state.profile_sec
        END,
        latest_nsec = CASE
            WHEN account_label_state.profile_event_id = 0
              OR (excluded.did_sec, excluded.did_nsec, excluded.did_sub)
              >= (account_label_state.profile_sec, account_label_state.profile_nsec, account_label_state.profile_sub)
            THEN excluded.did_nsec
            ELSE account_label_state.profile_nsec
        END,
        latest_sub = CASE
            WHEN account_label_state.profile_event_id = 0
              OR (excluded.did_sec, excluded.did_nsec, excluded.did_sub)
              >= (account_label_state.profile_sec, account_label_state.profile_nsec, account_label_state.profile_sub)
            THEN excluded.did_sub
            ELSE account_label_state.profile_sub
        END,
        active_until_sec = CASE
            WHEN excluded.did_until_sec IS NULL THEN account_label_state.profile_until_sec
            WHEN account_label_state.profile_until_sec IS NULL THEN excluded.did_until_sec
            WHEN (excluded.did_until_sec, excluded.did_until_nsec)
              >= (account_label_state.profile_until_sec, account_label_state.profile_until_nsec)
            THEN excluded.did_until_sec
            ELSE account_label_state.profile_until_sec
        END,
        active_until_nsec = CASE
            WHEN excluded.did_until_sec IS NULL THEN account_label_state.profile_until_nsec
            WHEN account_label_state.profile_until_sec IS NULL THEN excluded.did_until_nsec
            WHEN (excluded.did_until_sec, excluded.did_until_nsec)
              >= (account_label_state.profile_until_sec, account_label_state.profile_until_nsec)
            THEN excluded.did_until_nsec
            ELSE account_label_state.profile_until_nsec
        END
    WHERE account_label_state.did_event_id = 0
       OR (excluded.did_sec, excluded.did_nsec, excluded.did_sub, excluded.did_upstream_seq, excluded.did_batch_pos, excluded.did_event_id)
        > (account_label_state.did_sec, account_label_state.did_nsec, account_label_state.did_sub, account_label_state.did_upstream_seq, account_label_state.did_batch_pos, account_label_state.did_event_id);
END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER account_label_state_on_profile AFTER INSERT ON label_events
WHEN NEW.subject_uri GLOB 'at://did:?*:?*/app.bsky.actor.profile/self'
  AND length(NEW.subject_uri) > 37
  AND substr(NEW.subject_uri, length(NEW.subject_uri) - 27) = '/app.bsky.actor.profile/self'
  AND instr(substr(NEW.subject_uri, 6, length(NEW.subject_uri) - 33), '/') = 0
BEGIN
    INSERT INTO account_label_state (
        labeler_id, value, account_did,
        profile_sec, profile_nsec, profile_sub, profile_upstream_seq, profile_batch_pos, profile_event_id,
        profile_until_sec, profile_until_nsec,
        latest_sec, latest_nsec, latest_sub,
        active_until_sec, active_until_nsec
    ) VALUES (
        NEW.labeler_id,
        NEW.value,
        substr(NEW.subject_uri, 6, length(NEW.subject_uri) - 33),
        NEW.created_sec,
        NEW.created_nsec,
        NEW.created_sub,
        NEW.upstream_sequence,
        NEW.batch_position,
        NEW.id,
        CASE
            WHEN NEW.negated != 0 THEN NULL
            WHEN NEW.expires_sec IS NULL THEN 9223372036854775807
            ELSE NEW.expires_sec
        END,
        CASE
            WHEN NEW.negated = 0 AND NEW.expires_sec IS NOT NULL THEN NEW.expires_nsec
            ELSE 0
        END,
        NEW.created_sec,
        NEW.created_nsec,
        NEW.created_sub,
        CASE
            WHEN NEW.negated != 0 THEN NULL
            WHEN NEW.expires_sec IS NULL THEN 9223372036854775807
            ELSE NEW.expires_sec
        END,
        CASE
            WHEN NEW.negated = 0 AND NEW.expires_sec IS NOT NULL THEN NEW.expires_nsec
            ELSE 0
        END
    )
    ON CONFLICT (labeler_id, value, account_did) DO UPDATE SET
        profile_sec = excluded.profile_sec,
        profile_nsec = excluded.profile_nsec,
        profile_sub = excluded.profile_sub,
        profile_upstream_seq = excluded.profile_upstream_seq,
        profile_batch_pos = excluded.profile_batch_pos,
        profile_event_id = excluded.profile_event_id,
        profile_until_sec = excluded.profile_until_sec,
        profile_until_nsec = excluded.profile_until_nsec,
        latest_sec = CASE
            WHEN account_label_state.did_event_id = 0
              OR (excluded.profile_sec, excluded.profile_nsec, excluded.profile_sub)
              >= (account_label_state.did_sec, account_label_state.did_nsec, account_label_state.did_sub)
            THEN excluded.profile_sec
            ELSE account_label_state.did_sec
        END,
        latest_nsec = CASE
            WHEN account_label_state.did_event_id = 0
              OR (excluded.profile_sec, excluded.profile_nsec, excluded.profile_sub)
              >= (account_label_state.did_sec, account_label_state.did_nsec, account_label_state.did_sub)
            THEN excluded.profile_nsec
            ELSE account_label_state.did_nsec
        END,
        latest_sub = CASE
            WHEN account_label_state.did_event_id = 0
              OR (excluded.profile_sec, excluded.profile_nsec, excluded.profile_sub)
              >= (account_label_state.did_sec, account_label_state.did_nsec, account_label_state.did_sub)
            THEN excluded.profile_sub
            ELSE account_label_state.did_sub
        END,
        active_until_sec = CASE
            WHEN excluded.profile_until_sec IS NULL THEN account_label_state.did_until_sec
            WHEN account_label_state.did_until_sec IS NULL THEN excluded.profile_until_sec
            WHEN (excluded.profile_until_sec, excluded.profile_until_nsec)
              >= (account_label_state.did_until_sec, account_label_state.did_until_nsec)
            THEN excluded.profile_until_sec
            ELSE account_label_state.did_until_sec
        END,
        active_until_nsec = CASE
            WHEN excluded.profile_until_sec IS NULL THEN account_label_state.did_until_nsec
            WHEN account_label_state.did_until_sec IS NULL THEN excluded.profile_until_nsec
            WHEN (excluded.profile_until_sec, excluded.profile_until_nsec)
              >= (account_label_state.did_until_sec, account_label_state.did_until_nsec)
            THEN excluded.profile_until_nsec
            ELSE account_label_state.did_until_nsec
        END
    WHERE account_label_state.profile_event_id = 0
       OR (excluded.profile_sec, excluded.profile_nsec, excluded.profile_sub, excluded.profile_upstream_seq, excluded.profile_batch_pos, excluded.profile_event_id)
        > (account_label_state.profile_sec, account_label_state.profile_nsec, account_label_state.profile_sub, account_label_state.profile_upstream_seq, account_label_state.profile_batch_pos, account_label_state.profile_event_id);
END;
-- +goose StatementEnd

-- +goose Down
DROP TRIGGER IF EXISTS account_label_state_on_profile;
DROP TRIGGER IF EXISTS account_label_state_on_did;
DROP TABLE IF EXISTS account_label_state;
