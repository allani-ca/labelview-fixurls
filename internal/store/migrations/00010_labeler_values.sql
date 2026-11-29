-- +goose Up
-- Materialize per-(labeler, value) summary metrics across all label events
-- (accounts, profiles, posts, lists, and all other lexicons) so clients can
-- list every label value an issuer has ever used in O(log N + limit).

CREATE TABLE labeler_values (
    labeler_id INTEGER NOT NULL REFERENCES labeler_ids(id),
    value TEXT NOT NULL,
    applied_count INTEGER NOT NULL DEFAULT 0,
    negated_count INTEGER NOT NULL DEFAULT 0,
    first_sec INTEGER NOT NULL,
    first_nsec INTEGER NOT NULL DEFAULT 0,
    latest_sec INTEGER NOT NULL,
    latest_nsec INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (labeler_id, value)
) WITHOUT ROWID;

INSERT INTO labeler_values (
    labeler_id, value, applied_count, negated_count,
    first_sec, first_nsec, latest_sec, latest_nsec
)
SELECT
    labeler_id,
    value,
    CASE WHEN negated = 0 THEN 1 ELSE 0 END,
    CASE WHEN negated != 0 THEN 1 ELSE 0 END,
    created_sec,
    created_nsec,
    created_sec,
    created_nsec
FROM label_events
WHERE 1 = 1
ON CONFLICT (labeler_id, value) DO UPDATE SET
    applied_count = labeler_values.applied_count + excluded.applied_count,
    negated_count = labeler_values.negated_count + excluded.negated_count,
    first_sec = CASE
        WHEN (excluded.first_sec, excluded.first_nsec) < (labeler_values.first_sec, labeler_values.first_nsec)
        THEN excluded.first_sec
        ELSE labeler_values.first_sec
    END,
    first_nsec = CASE
        WHEN (excluded.first_sec, excluded.first_nsec) < (labeler_values.first_sec, labeler_values.first_nsec)
        THEN excluded.first_nsec
        ELSE labeler_values.first_nsec
    END,
    latest_sec = CASE
        WHEN (excluded.latest_sec, excluded.latest_nsec) > (labeler_values.latest_sec, labeler_values.latest_nsec)
        THEN excluded.latest_sec
        ELSE labeler_values.latest_sec
    END,
    latest_nsec = CASE
        WHEN (excluded.latest_sec, excluded.latest_nsec) > (labeler_values.latest_sec, labeler_values.latest_nsec)
        THEN excluded.latest_nsec
        ELSE labeler_values.latest_nsec
    END;

CREATE INDEX labeler_values_latest
    ON labeler_values (labeler_id, latest_sec DESC, latest_nsec DESC, value ASC);

-- +goose StatementBegin
CREATE TRIGGER labeler_values_on_event AFTER INSERT ON label_events
BEGIN
    INSERT INTO labeler_values (
        labeler_id, value, applied_count, negated_count,
        first_sec, first_nsec, latest_sec, latest_nsec
    ) VALUES (
        NEW.labeler_id,
        NEW.value,
        CASE WHEN NEW.negated = 0 THEN 1 ELSE 0 END,
        CASE WHEN NEW.negated != 0 THEN 1 ELSE 0 END,
        NEW.created_sec,
        NEW.created_nsec,
        NEW.created_sec,
        NEW.created_nsec
    )
    ON CONFLICT (labeler_id, value) DO UPDATE SET
        applied_count = labeler_values.applied_count + excluded.applied_count,
        negated_count = labeler_values.negated_count + excluded.negated_count,
        first_sec = CASE
            WHEN (excluded.first_sec, excluded.first_nsec) < (labeler_values.first_sec, labeler_values.first_nsec)
            THEN excluded.first_sec
            ELSE labeler_values.first_sec
        END,
        first_nsec = CASE
            WHEN (excluded.first_sec, excluded.first_nsec) < (labeler_values.first_sec, labeler_values.first_nsec)
            THEN excluded.first_nsec
            ELSE labeler_values.first_nsec
        END,
        latest_sec = CASE
            WHEN (excluded.latest_sec, excluded.latest_nsec) > (labeler_values.latest_sec, labeler_values.latest_nsec)
            THEN excluded.latest_sec
            ELSE labeler_values.latest_sec
        END,
        latest_nsec = CASE
            WHEN (excluded.latest_sec, excluded.latest_nsec) > (labeler_values.latest_sec, labeler_values.latest_nsec)
            THEN excluded.latest_nsec
            ELSE labeler_values.latest_nsec
        END;
END;
-- +goose StatementEnd

-- +goose Down
DROP TRIGGER IF EXISTS labeler_values_on_event;
DROP TABLE IF EXISTS labeler_values;
