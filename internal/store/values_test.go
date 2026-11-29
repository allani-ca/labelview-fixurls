package store

import (
	"context"
	"database/sql"
	"io/fs"
	"path/filepath"
	"testing"
	"time"

	"github.com/pressly/goose/v3"
	"pgregory.net/rapid"
)

// TestLabelerValuesModelProperty verifies labeler_values (maintained via
// triggers across relay and origin backfill with deduplication) and
// ListLabelerValues pagination match an exact reference model.
func TestLabelerValuesModelProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		ctx := context.Background()
		db, err := Open(ctx, ":memory:")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		labelers := []string{"did:plc:lbl1", "did:plc:lbl2"}
		vals := []string{"harassment", "spam", "!hide", "impersonation", "custom"}
		subjects := []string{
			"did:plc:u1",
			"at://did:plc:u1/app.bsky.actor.profile/self",
			"at://did:plc:u1/app.bsky.feed.post/p1",
			"at://did:plc:u2/app.bsky.graph.list/l1",
		}
		for _, l := range labelers {
			if err := db.UpsertOrigins(ctx, []Origin{{DID: l}}); err != nil {
				t.Fatal(err)
			}
		}

		base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
		type refStats struct {
			applied int64
			negated int64
			first   time.Time
			latest  time.Time
		}
		type refKey struct{ labeler, value string }
		model := map[refKey]*refStats{}
		seenCanon := map[string]bool{}
		relaySeq := int64(1)
		originSeq := map[string]int64{}

		steps := rapid.IntRange(8, 40).Draw(t, "steps")
		for range steps {
			labeler := rapid.SampledFrom(labelers).Draw(t, "labeler")
			val := rapid.SampledFrom(vals).Draw(t, "val")
			subj := rapid.SampledFrom(subjects).Draw(t, "subj")
			offsetSec := rapid.Int64Range(-10, 10).Draw(t, "offsetSec")
			nsec := rapid.SampledFrom([]int{0, 250000000}).Draw(t, "nsec")
			created := base.Add(time.Duration(offsetSec)*time.Second + time.Duration(nsec)*time.Nanosecond)
			negated := rapid.Bool().Draw(t, "negated")

			ev := Event{
				UpstreamSequence: relaySeq,
				BatchPosition:    0,
				LabelerDID:       labeler,
				SubjectURI:       subj,
				Value:            val,
				Negated:          negated,
				CreatedAt:        created,
			}
			if rapid.Bool().Draw(t, "viaOrigin") {
				originSeq[labeler]++
				if _, _, err := db.ApplyOriginFrame(ctx, OriginFrame{
					DID: labeler, Seq: originSeq[labeler], ReceivedAt: base, Events: []Event{ev},
				}); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := db.ApplyFrame(ctx, Frame{
					Sequence: relaySeq, ReceivedAt: base, Events: []Event{ev},
				}); err != nil {
					t.Fatal(err)
				}
			}
			relaySeq++

			h := string(canonicalHash(labeler, subj, "", val, negated, encodeTime(created), ""))
			if seenCanon[h] {
				continue
			}
			seenCanon[h] = true

			k := refKey{labeler: labeler, value: val}
			st := model[k]
			if st == nil {
				st = &refStats{first: created, latest: created}
				model[k] = st
			}
			if negated {
				st.negated++
			} else {
				st.applied++
			}
			if created.Before(st.first) {
				st.first = created
			}
			if created.After(st.latest) {
				st.latest = created
			}
		}

		pageSize := rapid.IntRange(1, 3).Draw(t, "pageSize")
		for _, labeler := range labelers {
			want := map[string]*refStats{}
			for k, st := range model {
				if k.labeler == labeler {
					want[k.value] = st
				}
			}

			var got []LabelerValue
			var pos LabelerValuePosition
			for {
				page, next, err := db.ListLabelerValues(ctx, LabelerValueQuery{
					LabelerDID: labeler,
					Before:     pos,
					Limit:      pageSize,
				})
				if err != nil {
					t.Fatalf("ListLabelerValues(%s): %v", labeler, err)
				}
				got = append(got, page...)
				if next == nil {
					break
				}
				pos = *next
			}

			if len(got) != len(want) {
				t.Fatalf("%s: got %d (%+v), want %d", labeler, len(got), got, len(want))
			}
			for i, item := range got {
				if i > 0 {
					prev := got[i-1]
					if item.LatestActivityAt.After(prev.LatestActivityAt) ||
						(item.LatestActivityAt.Equal(prev.LatestActivityAt) && item.Value <= prev.Value) {
						t.Fatalf("%s: out of order %+v after %+v", labeler, item, prev)
					}
				}
				w, ok := want[item.Value]
				if !ok {
					t.Fatalf("%s: unexpected value %q", labeler, item.Value)
				}
				if item.AppliedCount != w.applied || item.NegatedCount != w.negated ||
					!item.FirstSeenAt.Equal(w.first) || !item.LatestActivityAt.Equal(w.latest) {
					t.Fatalf("%s/%s: got %+v, want %+v", labeler, item.Value, item, *w)
				}
			}
		}
	})
}

// TestLabelerValuesUpgradeFromV9 checks migration 10 backfills labeler_values
// accurately from existing v9 label_events across multiple target types.
func TestLabelerValuesUpgradeFromV9(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "upgrade_v10.db")

	registerSQLiteFuncs()
	rawDB, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	migrations, err := fs.Sub(migrationFiles, "migrations")
	if err != nil {
		t.Fatal(err)
	}
	provider, err := goose.NewProvider(goose.DialectSQLite3, rawDB, migrations)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.UpTo(ctx, 9); err != nil {
		t.Fatal(err)
	}

	if _, err := rawDB.ExecContext(ctx, `INSERT INTO labeler_ids (id, did) VALUES (1, 'did:plc:northsky')`); err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	insertV9 := func(seq int64, uri, val string, neg int, created time.Time) {
		t.Helper()
		hash := canonicalHash("did:plc:northsky", uri, "", val, neg != 0, encodeTime(created), "")
		if _, err := rawDB.ExecContext(ctx, `
			INSERT INTO label_events (
				sequence, upstream_sequence, batch_position, labeler_id,
				subject_uri, subject_cid, value, negated,
				created_sec, created_nsec, created_sub,
				expires_sec, expires_nsec,
				received_sec, received_nsec, via, canonical_hash
			) VALUES (?, ?, 0, 1, ?, '', ?, ?, ?, ?, '', NULL, 0, ?, 0, 0, ?)`,
			seq, seq, uri, val, neg,
			created.UTC().Unix(), created.UTC().Nanosecond(), t0.Unix(), hash); err != nil {
			t.Fatal(err)
		}
	}

	insertV9(1, "did:plc:a1", "harassment", 0, t0.Add(2*time.Minute))
	insertV9(2, "at://did:plc:a1/app.bsky.feed.post/p1", "harassment", 0, t0.Add(500*time.Millisecond))
	insertV9(3, "did:plc:a1", "harassment", 1, t0.Add(5*time.Minute+125*time.Millisecond))
	insertV9(4, "at://did:plc:a2/app.bsky.graph.list/l1", "!hide", 0, t0.Add(3*time.Minute))

	if err := rawDB.Close(); err != nil {
		t.Fatal(err)
	}

	upgraded := openTestStore(t, path)
	vals, next, err := upgraded.ListLabelerValues(ctx, LabelerValueQuery{LabelerDID: "did:plc:northsky"})
	if err != nil || next != nil || len(vals) != 2 {
		t.Fatalf("upgraded values = %+v, next=%v, err=%v", vals, next, err)
	}
	if vals[0].Value != "harassment" || vals[0].AppliedCount != 2 || vals[0].NegatedCount != 1 ||
		!vals[0].FirstSeenAt.Equal(t0.Add(500*time.Millisecond)) ||
		!vals[0].LatestActivityAt.Equal(t0.Add(5*time.Minute+125*time.Millisecond)) {
		t.Fatalf("vals[0] = %+v", vals[0])
	}
	if vals[1].Value != "!hide" || vals[1].AppliedCount != 1 || vals[1].NegatedCount != 0 ||
		!vals[1].FirstSeenAt.Equal(t0.Add(3*time.Minute)) || !vals[1].LatestActivityAt.Equal(t0.Add(3*time.Minute)) {
		t.Fatalf("vals[1] = %+v", vals[1])
	}
}
