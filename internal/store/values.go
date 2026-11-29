package store

import (
	"context"
	"time"
)

// LabelerValue summarizes one distinct label value emitted by a labeler DID
// across all target types (accounts, profiles, posts, lists, and other records).
type LabelerValue struct {
	Value            string
	AppliedCount     int64
	NegatedCount     int64
	FirstSeenAt      time.Time
	LatestActivityAt time.Time
}

// LabelerValuePosition identifies one row in a paginated labeler-values listing.
type LabelerValuePosition struct {
	Sec   int64  `json:"sec"`
	Nsec  int64  `json:"nsec,omitempty"`
	Value string `json:"val"`
}

// LabelerValueQuery selects a page of distinct label values used by one labeler.
type LabelerValueQuery struct {
	LabelerDID string
	Before     LabelerValuePosition
	Limit      int
}

// ListLabelerValues pages distinct label values emitted by query.LabelerDID,
// ordered newest activity first (ties broken by ascending value).
func (s *Store) ListLabelerValues(ctx context.Context, query LabelerValueQuery) ([]LabelerValue, *LabelerValuePosition, error) {
	if query.Limit == 0 {
		query.Limit = 50
	}
	if query.Limit < 1 || query.Limit > 200 {
		return nil, nil, ErrInvalidLimit
	}
	issuer, found, err := s.lookupLabelerID(ctx, query.LabelerDID)
	if err != nil || !found {
		return []LabelerValue{}, nil, err
	}

	stmt := `SELECT value, applied_count, negated_count, first_sec, first_nsec, latest_sec, latest_nsec
		FROM labeler_values
		WHERE labeler_id = ?`
	args := []any{issuer}
	if query.Before.Value != "" {
		// Index order is (latest_sec DESC, latest_nsec DESC, value ASC).
		stmt += ` AND (
			latest_sec < ?
			OR (latest_sec = ? AND latest_nsec < ?)
			OR (latest_sec = ? AND latest_nsec = ? AND value > ?)
		)`
		args = append(args,
			query.Before.Sec,
			query.Before.Sec, query.Before.Nsec,
			query.Before.Sec, query.Before.Nsec, query.Before.Value,
		)
	}
	stmt += " ORDER BY latest_sec DESC, latest_nsec DESC, value ASC LIMIT ?"
	args = append(args, query.Limit+1)

	rows, err := s.readDB.QueryContext(ctx, stmt, args...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	values := make([]LabelerValue, 0, query.Limit)
	for rows.Next() {
		if len(values) == query.Limit {
			last := values[query.Limit-1]
			return values, &LabelerValuePosition{
				Sec:   last.LatestActivityAt.Unix(),
				Nsec:  int64(last.LatestActivityAt.Nanosecond()),
				Value: last.Value,
			}, nil
		}
		var item LabelerValue
		var firstSec, firstNsec, latestSec, latestNsec int64
		if err := rows.Scan(
			&item.Value, &item.AppliedCount, &item.NegatedCount,
			&firstSec, &firstNsec, &latestSec, &latestNsec,
		); err != nil {
			return nil, nil, err
		}
		item.FirstSeenAt = time.Unix(firstSec, firstNsec).UTC()
		item.LatestActivityAt = time.Unix(latestSec, latestNsec).UTC()
		values = append(values, item)
	}
	return values, nil, rows.Err()
}
