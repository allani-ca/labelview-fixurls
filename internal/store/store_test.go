package store

import (
	"context"
	"database/sql"
	"errors"
	"io/fs"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pressly/goose/v3"
)

func openTestStore(t *testing.T, path string) *Store {
	t.Helper()
	db, err := Open(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestBindRelayImmutability(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	if err := db.BindRelay(ctx, "https://relay.example"); err != nil {
		t.Fatal(err)
	}
	if err := db.BindRelay(ctx, "https://relay.example"); err != nil {
		t.Fatal(err)
	}
	if err := db.BindRelay(ctx, "https://other.example"); !errors.Is(err, ErrRelayMismatch) {
		t.Fatalf("mismatched relay error = %v, want ErrRelayMismatch", err)
	}
}

func TestOpenConfiguresSQLitePragmas(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, filepath.Join(t.TempDir(), "pragmas.db"))

	var journalMode string
	var synchronous, tempStore int
	if err := db.db.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&journalMode); err != nil {
		t.Fatal(err)
	}
	if err := db.db.QueryRowContext(ctx, "PRAGMA synchronous").Scan(&synchronous); err != nil {
		t.Fatal(err)
	}
	if err := db.db.QueryRowContext(ctx, "PRAGMA temp_store").Scan(&tempStore); err != nil {
		t.Fatal(err)
	}
	if strings.ToLower(journalMode) != "wal" || synchronous != 1 || tempStore != 1 {
		t.Fatalf("pragmas = journal_mode=%q synchronous=%d temp_store=%d, want wal/1/1",
			journalMode, synchronous, tempStore)
	}
	var queryOnly int
	if err := db.readDB.QueryRowContext(ctx, "PRAGMA query_only").Scan(&queryOnly); err != nil {
		t.Fatal(err)
	}
	if queryOnly != 1 || db.readDB == db.db {
		t.Fatalf("read pool not configured read-only: query_only=%d sameDB=%v", queryOnly, db.readDB == db.db)
	}
}

// TestConcurrentReadersDuringWriteTx verifies file-backed WAL reads execute
// concurrently on the dedicated read pool without waiting behind an active
// writer transaction on s.db.
func TestConcurrentReadersDuringWriteTx(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, filepath.Join(t.TempDir(), "concurrent.db"))
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	if err := db.ApplyFrame(ctx, Frame{
		Sequence: 1, ReceivedAt: base,
		Events: []Event{{
			UpstreamSequence: 1, LabelerDID: "did:plc:lbl", SubjectURI: "did:plc:acct",
			Value: "spam", CreatedAt: base,
		}},
	}); err != nil {
		t.Fatal(err)
	}

	// Hold an active write lock on the single writer connection.
	conn, err := db.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = conn.ExecContext(context.Background(), "ROLLBACK") }()

	readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := db.ListEvents(readCtx, EventQuery{LabelerDID: "did:plc:lbl", Limit: 10}); err != nil {
				errs <- err
				return
			}
			if _, _, err := db.ListActiveTargets(readCtx, TargetQuery{LabelerDID: "did:plc:lbl", Value: "spam", Limit: 10}); err != nil {
				errs <- err
				return
			}
			if _, _, err := db.ListLabelerValues(readCtx, LabelerValueQuery{LabelerDID: "did:plc:lbl", Limit: 10}); err != nil {
				errs <- err
				return
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent reader blocked or failed during write tx: %v", err)
	}
}

// TestRejectedOriginFrameAppliesNoEvents is a regression test ensuring that an
// OriginFrame carrying RejectedReason advances the origin cursor and counts
// the rejection without persisting any attached Events.
func TestRejectedOriginFrameAppliesNoEvents(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	const did = "did:plc:origin"
	if err := db.UpsertOrigins(ctx, []Origin{{DID: did}}); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	applied, dup, err := db.ApplyOriginFrame(ctx, OriginFrame{
		DID:            did,
		Seq:            1,
		ReceivedAt:     now,
		RejectedReason: "UndecodableLabel: bad",
		Events: []Event{{
			UpstreamSequence: 1, LabelerDID: did, SubjectURI: "did:plc:subj",
			Value: "spam", CreatedAt: now,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if applied != 0 || dup != 0 {
		t.Fatalf("rejected frame applied=%d dup=%d, want 0/0", applied, dup)
	}
	page, err := db.ListEvents(ctx, EventQuery{LabelerDID: did})
	if err != nil || len(page.Events) != 0 {
		t.Fatalf("rejected frame persisted events: %+v, %v", page, err)
	}
	orig, ok, err := db.GetOrigin(ctx, did)
	if err != nil || !ok || orig.Cursor != 1 || orig.RejectedMessages != 1 {
		t.Fatalf("origin = %+v, %v, %v", orig, ok, err)
	}
}

// TestEmptyLabelerDIDRollsBackFrame is a regression test ensuring that an event
// with an empty LabelerDID is rejected and rolls back the entire frame.
func TestEmptyLabelerDIDRollsBackFrame(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	now := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	err := db.ApplyFrame(ctx, Frame{
		Sequence:   1,
		ReceivedAt: now,
		Events: []Event{
			{LabelerDID: "did:plc:good", SubjectURI: "did:plc:s1", Value: "spam", CreatedAt: now, BatchPosition: 0},
			{LabelerDID: "", SubjectURI: "did:plc:s2", Value: "spam", CreatedAt: now, BatchPosition: 1},
		},
	})
	if err == nil {
		t.Fatal("expected empty LabelerDID to fail and roll back frame")
	}
	st, err := db.State(ctx)
	if err != nil || st.Cursor != 0 {
		t.Fatalf("cursor advanced after rollback: %+v, %v", st, err)
	}
	page, err := db.ListEvents(ctx, EventQuery{LabelerDID: "did:plc:good"})
	if err != nil || len(page.Events) != 0 {
		t.Fatalf("rolled-back frame persisted events: %+v, %v", page, err)
	}
}

// TestUpgradeFromV1 checks the real schema upgrade path from migration v1
// through v7 compact integer timestamps, preserving events, expires_at,
// signatures, record queueing, sub-nanosecond ordering, and canonical dedup.
func TestUpgradeFromV1(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "upgrade.db")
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
	if _, err := provider.UpTo(ctx, 1); err != nil {
		t.Fatal(err)
	}
	createdAt := "2026-01-01T12:00:00.500000000Z"
	expiresAt := "2026-06-01T00:00:00.125000000Z"
	sig := []byte{0xde, 0xad, 0xbe, 0xef}
	const oldPost = "at://did:plc:old-b/app.bsky.feed.post/one"
	for i, uri := range []string{"did:plc:old-a", oldPost} {
		var exp any
		var rowSig any
		if i == 1 {
			exp = expiresAt
			rowSig = sig
		}
		if _, err := rawDB.ExecContext(ctx, `
			INSERT INTO label_events (sequence, upstream_sequence, batch_position, labeler_did,
				subject_uri, subject_cid, value, negated, created_at, expires_at, received_at, signature)
			VALUES (?, ?, ?, 'did:plc:labeler', ?, '', 'old', 0, ?, ?, '2026-01-01T13:00:00.000000000Z', ?)`,
			100+i, int64(10+i), i, uri, createdAt, exp, rowSig); err != nil {
			t.Fatal(err)
		}
	}
	if err := rawDB.Close(); err != nil {
		t.Fatal(err)
	}

	upgraded := openTestStore(t, path)
	due, err := upgraded.DueRecords(ctx, time.Now(), 10)
	if err != nil || len(due) != 1 || due[0] != oldPost {
		t.Fatalf("upgrade lost historical record: %v %v", due, err)
	}
	page, err := upgraded.ListEvents(ctx, EventQuery{LabelerDID: "did:plc:labeler", Limit: 10})
	if err != nil || len(page.Events) != 2 {
		t.Fatalf("upgraded rows = %+v, %v", page, err)
	}
	wantExp := time.Date(2026, 6, 1, 0, 0, 0, 125000000, time.UTC)
	if page.Events[0].SubjectURI != oldPost || page.Events[0].ExpiresAt == nil || !page.Events[0].ExpiresAt.Equal(wantExp) || string(page.Events[0].Signature) != string(sig) {
		t.Fatalf("upgraded event metadata = %+v, want expires=%v sig=%x", page.Events[0], wantExp, sig)
	}
	if page.Events[1].ExpiresAt != nil || len(page.Events[1].Signature) != 0 {
		t.Fatalf("upgraded event with NULL expires/sig = %+v", page.Events[1])
	}

	// Fresh sub-nanosecond row orders cleanly against migrated rows.
	createdAtTime, err := time.Parse(time.RFC3339, "2026-01-01T12:00:00.5000000005Z")
	if err != nil {
		t.Fatal(err)
	}
	if err := upgraded.ApplyFrame(ctx, Frame{Sequence: 200, ReceivedAt: time.Now(), Events: []Event{{
		LabelerDID: "did:plc:labeler", SubjectURI: "did:plc:old-c", Value: "new",
		CreatedAt: createdAtTime, CreatedKey: "2026-01-01T12:00:00.5000000005",
	}}}); err != nil {
		t.Fatal(err)
	}
	// Canonical duplicate against a migrated v1 row must collapse.
	dup := Event{
		Sequence: 201, UpstreamSequence: 10, BatchPosition: 0, LabelerDID: "did:plc:labeler",
		SubjectURI: "did:plc:old-a", Value: "old",
		CreatedAt: time.Date(2026, 1, 1, 12, 0, 0, 500000000, time.UTC),
	}
	if err := upgraded.ApplyFrame(ctx, Frame{Sequence: 201, ReceivedAt: time.Now(), Events: []Event{dup}}); err != nil {
		t.Fatal(err)
	}
	page, err = upgraded.ListEvents(ctx, EventQuery{LabelerDID: "did:plc:labeler", Limit: 10})
	if err != nil || len(page.Events) != 3 || page.Events[0].Value != "new" {
		t.Fatalf("upgraded events = %+v, %v", page, err)
	}
}

func TestStatsAggregation(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	if err := db.UpsertLabelers(ctx, []Labeler{{DID: "did:plc:lbl1", Endpoint: "https://lbl1.example", Enabled: true}}); err != nil {
		t.Fatal(err)
	}
	if err := db.UpsertOrigins(ctx, []Origin{{DID: "did:plc:lbl1", Endpoint: "https://lbl1.example"}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.ApplyOriginFrame(ctx, OriginFrame{
		DID: "did:plc:lbl1", Seq: 1, ReceivedAt: base,
		Events: []Event{
			{UpstreamSequence: 1, BatchPosition: 0, LabelerDID: "did:plc:lbl1", SubjectURI: "did:plc:u1", Value: "spam", CreatedAt: base},
			{UpstreamSequence: 1, BatchPosition: 1, LabelerDID: "did:plc:lbl1", SubjectURI: "did:plc:u1", Value: "spam", Negated: true, CreatedAt: base.Add(time.Minute)},
		},
	}); err != nil {
		t.Fatal(err)
	}

	st, err := db.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.DatabaseBytes <= 0 || st.RegisteredLabelers != 1 || st.EnabledLabelers != 1 ||
		st.TotalAppliedEvents != 1 || st.TotalNegatedEvents != 1 ||
		st.TotalLabelerValues != 1 || st.UniqueValueNames != 1 ||
		st.OriginLabelsApplied != 2 ||
		len(st.TopLabelers) != 1 || st.TopLabelers[0].DID != "did:plc:lbl1" ||
		len(st.TopValues) != 1 || st.TopValues[0].Value != "spam" {
		t.Fatalf("unexpected stats: %+v", st)
	}
}
