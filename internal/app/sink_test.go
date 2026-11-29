package app

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/api/atproto"

	"labelview/internal/relay"
	"labelview/internal/store"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func testSink(db *store.Store) sink {
	return sink{store: db, collections: []string{"app.bsky.labeler.service"}, logger: quietLogger()}
}

// TestApplyLabelsRejectsMalformedLabels checks that deterministically invalid
// batches are rejected whole, without advancing the cursor, and that the
// quarantine path records them durably and lets the stream continue.
func TestApplyLabelsRejectsMalformedLabels(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ingest := testSink(db)

	negated := true
	batch := relay.Labels{
		Gaps: []relay.Gap{{After: 0, Before: 12, Reason: "BootstrapHistory"}}, Seq: 12,
		UpstreamSeq: 345, Src: "did:plc:labeler", Raw: []byte("raw-frame"),
		RawLabels: [][]byte{[]byte("raw-0"), []byte("raw-1")},
		Labels: []*atproto.LabelDefs_Label{
			{Src: "did:plc:labeler", Uri: "did:plc:subject", Val: "spam", Cts: "2026-11-28T03:00:00Z", Neg: &negated},
			{Src: "did:plc:labeler", Uri: "did:plc:other", Val: "gore", Cts: "28 Nov 2026"},
		},
	}
	var rejected *relay.RejectedFrame
	if err := ingest.ApplyLabels(ctx, batch); !errors.As(err, &rejected) ||
		!strings.HasPrefix(rejected.Reason, "MalformedTimestamp") {
		t.Fatalf("expected a timestamp rejection, got %v", err)
	}
	batch.Labels[1].Cts = "2026-11-28T04:00:00Z"
	batch.Labels[1].Exp = new(string)
	*batch.Labels[1].Exp = "never"
	if err := ingest.ApplyLabels(ctx, batch); !errors.As(err, &rejected) ||
		!strings.HasPrefix(rejected.Reason, "MalformedExpiry") {
		t.Fatalf("expected an expiry rejection, got %v", err)
	}
	// A label whose signed src is not the batch's origin DID is a
	// misattribution attempt: the whole batch is rejected.
	var srcMismatch *relay.RejectedFrame
	batch.Labels[1].Exp = nil
	batch.Labels[1].Src = "did:plc:impostor"
	if err := ingest.ApplyLabels(ctx, batch); !errors.As(err, &srcMismatch) ||
		!strings.HasPrefix(srcMismatch.Reason, "LabelSrcMismatch") {
		t.Fatalf("expected a src mismatch rejection, got %v", err)
	}
	batch.Labels[1].Src = "did:plc:labeler"
	// An invalid batch DID is rejected before anything is stored.
	badDIDBatch := batch
	badDIDBatch.Src = "not-a-did"
	if err := ingest.ApplyLabels(ctx, badDIDBatch); !errors.As(err, &rejected) ||
		!strings.HasPrefix(rejected.Reason, "InvalidBatchDID") {
		t.Fatalf("expected a batch DID rejection, got %v", err)
	}

	state, err := db.State(ctx)
	if err != nil || state.Cursor != 0 || state.GapCount != 0 || state.QuarantineCount != 0 {
		t.Fatalf("rejected batches advanced the cursor: %+v, %v", state, err)
	}
	page, err := db.ListEvents(ctx, store.EventQuery{LabelerDID: "did:plc:labeler"})
	if err != nil || len(page.Events) != 0 {
		t.Fatalf("rejected batches persisted events: %+v, %v", page, err)
	}

	// The stream quarantines the frame with its reason and raw bytes.
	if err := ingest.Quarantine(ctx, relay.Quarantined{
		Seq: 12, Raw: batch.Raw, Reason: srcMismatch.Reason, Gaps: batch.Gaps,
	}); err != nil {
		t.Fatal(err)
	}
	state, err = db.State(ctx)
	if err != nil || state.Cursor != 12 || state.GapCount != 1 || state.QuarantineCount != 1 {
		t.Fatalf("quarantine did not advance the stream: %+v, %v", state, err)
	}
	quarantined, err := db.ListQuarantinedFrames(ctx)
	if err != nil || len(quarantined) != 1 || quarantined[0].Sequence != 12 ||
		!strings.HasPrefix(quarantined[0].Reason, "LabelSrcMismatch") ||
		string(quarantined[0].Raw) != "raw-frame" {
		t.Fatalf("quarantine record = %+v, %v", quarantined, err)
	}

	// A later batch applies normally.
	batch.Seq = 13
	batch.Gaps = nil
	if err := ingest.ApplyLabels(ctx, batch); err != nil {
		t.Fatal(err)
	}
	state, err = db.State(ctx)
	if err != nil || state.Cursor != 13 {
		t.Fatalf("accepted batch did not advance the cursor: %+v, %v", state, err)
	}
	page, err = db.ListEvents(ctx, store.EventQuery{LabelerDID: "did:plc:labeler"})
	if err != nil || len(page.Events) != 2 {
		t.Fatalf("accepted batch = %+v, %v", page, err)
	}
	events := page.Events
	byPosition := map[int]store.Event{events[0].BatchPosition: events[0], events[1].BatchPosition: events[1]}
	first := byPosition[0]
	second := byPosition[1]
	if !first.Negated || first.UpstreamSequence != 345 ||
		!first.CreatedAt.Equal(time.Date(2026, 11, 28, 3, 0, 0, 0, time.UTC)) ||
		string(first.RawCBOR) != "raw-0" {
		t.Fatalf("label conversion lost fields: %+v", first)
	}
	if second.Negated || second.ExpiresAt != nil || string(second.RawCBOR) != "raw-1" {
		t.Fatalf("unexpected negation or expiry: %+v", second)
	}
}

// TestApplyLabelsSubNanoTimestamps checks that creation timestamps with
// fractions beyond nanoseconds are accepted and keep full-precision order.
func TestApplyLabelsSubNanoTimestamps(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ingest := testSink(db)

	batch := relay.Labels{
		Seq: 1, UpstreamSeq: 1, Src: "did:plc:labeler",
		RawLabels: [][]byte{[]byte("a"), []byte("b")},
		Labels: []*atproto.LabelDefs_Label{
			{Src: "did:plc:labeler", Uri: "did:plc:one", Val: "one", Cts: "2026-11-28T03:00:00.1234567891Z"},
			{Src: "did:plc:labeler", Uri: "did:plc:two", Val: "two", Cts: "2026-11-28T03:00:00.1234567892Z"},
		},
	}
	if err := ingest.ApplyLabels(ctx, batch); err != nil {
		t.Fatal(err)
	}
	page, err := db.ListEvents(ctx, store.EventQuery{LabelerDID: "did:plc:labeler"})
	if err != nil || len(page.Events) != 2 {
		t.Fatalf("sub-nano batch = %+v, %v", page, err)
	}
	if page.Events[0].Value != "two" || page.Events[1].Value != "one" {
		t.Fatalf("sub-nanosecond order wrong: %+v", page.Events)
	}
}

// TestApplyLabelsRejectsUndecodableBatch checks the relay decoder's reject
// reason passes through to a rejection the stream can quarantine.
func TestApplyLabelsRejectsUndecodableBatch(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ingest := testSink(db)

	batch := relay.Labels{
		Seq: 30, UpstreamSeq: 1, Src: "did:plc:labeler", Raw: []byte("raw"),
		RejectReason: "UndecodableLabel: label 0 in batch 30: bad CBOR",
	}
	var rejected *relay.RejectedFrame
	if err := ingest.ApplyLabels(ctx, batch); !errors.As(err, &rejected) ||
		!strings.HasPrefix(rejected.Reason, "UndecodableLabel") {
		t.Fatalf("expected the decoder's reject reason, got %v", err)
	}
	state, err := db.State(ctx)
	if err != nil || state.Cursor != 0 {
		t.Fatalf("rejected batch advanced the cursor: %+v, %v", state, err)
	}
}

// TestApplyServiceValidatesDIDAndRecordsOrigin checks the service path: an
// invalid DID is quarantinable, and an inventory collection records the
// declaring DID as a backfill origin.
func TestApplyServiceValidatesDIDAndRecordsOrigin(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ingest := testSink(db)

	var rejected *relay.RejectedFrame
	if err := ingest.ApplyService(ctx, relay.Service{Seq: 3, Src: "not-a-did", Op: "delete"}); !errors.As(err, &rejected) ||
		!strings.HasPrefix(rejected.Reason, "InvalidServiceDID") {
		t.Fatalf("expected a service DID rejection, got %v", err)
	}
	if err := ingest.ApplyService(ctx, relay.Service{
		Seq: 4, Src: "did:plc:labeler", Op: "unknown-op", RejectReason: "UnknownServiceOperation: x",
	}); !errors.As(err, &rejected) {
		t.Fatalf("expected the decoder's reject reason, got %v", err)
	}

	if err := ingest.ApplyService(ctx, relay.Service{
		Seq: 5, Src: "did:plc:declared", Op: "create", Collection: "app.bsky.labeler.service",
	}); err != nil {
		t.Fatal(err)
	}
	origin, found, err := db.GetOrigin(ctx, "did:plc:declared")
	if err != nil || !found || origin.DiscoverySource != "declaration" || origin.Status != store.OriginPending {
		t.Fatalf("declared origin = %+v, %v", origin, err)
	}

	// A declaration outside the inventory is stored but not backfilled.
	if err := ingest.ApplyService(ctx, relay.Service{
		Seq: 6, Src: "did:plc:other-collection", Op: "create", Collection: "com.example.custom",
	}); err != nil {
		t.Fatal(err)
	}
	if _, found, err := db.GetOrigin(ctx, "did:plc:other-collection"); err != nil || found {
		t.Fatalf("unexpected origin: %v, %v", found, err)
	}

	// A delete declaration does not discover a new backfill origin.
	if err := ingest.ApplyService(ctx, relay.Service{
		Seq: 7, Src: "did:plc:deleted-service", Op: "delete", Collection: "app.bsky.labeler.service",
	}); err != nil {
		t.Fatal(err)
	}
	if _, found, err := db.GetOrigin(ctx, "did:plc:deleted-service"); err != nil || found {
		t.Fatalf("delete service event created origin: %v, %v", found, err)
	}
}

// TestReplaceRegistryIsolatesEntries checks the conversion layer: malformed
// optional fields are isolated per entry, invalid DIDs are rejected per entry
// with their raw bytes, and the valid majority applies.
func TestReplaceRegistryIsolatesEntries(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ingest := testSink(db)

	snapshot := relay.RegistrySnapshot{
		Entries: []relay.RegistryEntry{
			{
				Labeler: relay.Labeler{DID: "did:plc:good", Enabled: true, LastUpstreamSeq: ptr(7)},
				Raw:     []byte(`{"did":"did:plc:good","enabled":true}`),
			},
			{
				Labeler: relay.Labeler{DID: "did:plc:dated", Enabled: true, CreatedAt: "not-a-date"},
				Raw:     []byte(`{"did":"did:plc:dated","enabled":true,"createdAt":"not-a-date"}`),
			},
			{
				Labeler: relay.Labeler{DID: "bad did", Enabled: true},
				Raw:     []byte(`{"did":"bad did","enabled":true}`),
			},
		},
		Invalid: []relay.InvalidRegistryEntry{{
			DID: "did:plc:broken", Reason: "malformed registry entry JSON: type error",
			Raw: []byte(`{"did":"did:plc:broken","enabled":"yes"}`),
		}},
	}
	if err := ingest.ReplaceRegistry(ctx, snapshot); err != nil {
		t.Fatal(err)
	}
	labelers, err := db.ListLabelers(ctx, store.LabelerQuery{})
	if err != nil || len(labelers.Labelers) != 2 ||
		labelers.Labelers[0].DID != "did:plc:dated" || labelers.Labelers[1].DID != "did:plc:good" {
		t.Fatalf("registry = %+v, %v", labelers, err)
	}
	dated := labelers.Labelers[0]
	if !dated.CreatedAt.IsZero() {
		t.Fatalf("malformed createdAt was not isolated: %+v", dated)
	}
	rejected, err := db.ListRejectedRegistryEntries(ctx)
	if err != nil || len(rejected) != 2 {
		t.Fatalf("rejected entries = %+v, %v", rejected, err)
	}
	for _, entry := range rejected {
		if entry.DID == "did:plc:broken" && !strings.Contains(entry.Reason, "malformed registry entry JSON") {
			t.Fatalf("broken entry = %+v", entry)
		}
		if entry.DID == "bad did" && !strings.Contains(entry.Reason, "invalid") {
			t.Fatalf("bad-DID entry = %+v", entry)
		}
	}
	// Registry entries become backfill origins with their endpoint hint.
	origins, err := db.ListAllOrigins(ctx)
	if err != nil || len(origins) != 2 {
		t.Fatalf("origins = %+v, %v", origins, err)
	}
}

// TestCursorZeroMeansFreshDatabase checks the cursor contract that gates the
// relay client's bootstrap behavior.
func TestCursorZeroMeansFreshDatabase(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ingest := testSink(db)

	cursor, err := ingest.Cursor(ctx)
	if err != nil || cursor != nil {
		t.Fatalf("fresh cursor = %v, %v", cursor, err)
	}
	if err := ingest.ApplyService(ctx, relay.Service{Seq: 3, Src: "did:plc:labeler", Op: "delete"}); err != nil {
		t.Fatal(err)
	}
	cursor, err = ingest.Cursor(ctx)
	if err != nil || cursor == nil || *cursor != 3 {
		t.Fatalf("cursor after one frame = %v, %v", cursor, err)
	}
}

func ptr(value int64) *int64 { return &value }
