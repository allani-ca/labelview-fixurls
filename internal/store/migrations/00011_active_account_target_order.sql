-- +goose Up
CREATE INDEX account_label_did_applications
    ON account_label_state(labeler_id, value, did_sec DESC, did_nsec DESC, did_sub DESC, id DESC)
    WHERE did_until_sec IS NOT NULL;
CREATE INDEX account_label_profile_applications
    ON account_label_state(labeler_id, value, profile_sec DESC, profile_nsec DESC, profile_sub DESC, id DESC)
    WHERE profile_until_sec IS NOT NULL;

-- +goose Down
DROP INDEX account_label_profile_applications;
DROP INDEX account_label_did_applications;
