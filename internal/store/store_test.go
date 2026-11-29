package store

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pressly/goose/v3"
)

// testCreationKey mirrors the key format used by ingest paths, including
// fractional digits beyond nanoseconds.
func testCreationKey(instant time.Time, fraction string) string {
	if len(fraction) > CreationKeyFractionDigits {
		fraction = fraction[:CreationKeyFractionDigits]
	}
	return instant.UTC().Format(CreationKeyFormat) + "." + fraction +
		strings.Repeat("0", CreationKeyFractionDigits-len(fraction))
}

func TestFrameFailureRollsBackCursorAndEvents(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "labels.db")
	db := openTestStore(t, path)
	receivedAt := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	label := Event{
		LabelerDID: "did:plc:labeler",
		SubjectURI: "did:plc:account",
		Value:      "spam",
		CreatedAt:  receivedAt.Add(-time.Hour),
	}

	frame := Frame{
		Sequence: 10, ReceivedAt: receivedAt,
		Events: []Event{label, {LabelerDID: label.LabelerDID, BatchPosition: 1}},
	}
	if err := db.ApplyFrame(ctx, frame); err == nil {
		t.Fatal("expected invalid event to reject the entire frame")
	}
	state, err := db.State(ctx)
	if err != nil || state.Cursor != 0 {
		t.Fatalf("failed frame advanced the cursor: %+v, %v", state, err)
	}
	page, err := db.ListEvents(ctx, EventQuery{LabelerDID: label.LabelerDID})
	if err != nil || len(page.Events) != 0 {
		t.Fatalf("failed frame persisted events: %+v, %v", page, err)
	}

	frame.Events = frame.Events[:1]
	for range 2 {
		if err := db.ApplyFrame(ctx, frame); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = openTestStore(t, path)
	state, err = db.State(ctx)
	if err != nil || state.Cursor != 10 || !state.LastFrameAt.Equal(receivedAt) {
		t.Fatalf("reopened cursor = %+v, %v", state, err)
	}
	page, err = db.ListEvents(ctx, EventQuery{LabelerDID: label.LabelerDID})
	if err != nil || len(page.Events) != 1 {
		t.Fatalf("replayed frame changed event count: %+v, %v", page, err)
	}
}

func TestEventsPageByCreationTimeAndID(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	createdAt := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	receivedAt := createdAt.Add(time.Hour)
	expiresAt := createdAt.Add(24 * time.Hour)
	label := Event{
		LabelerDID:       "did:plc:labeler",
		SubjectURI:       "at://did:plc:account/app.bsky.feed.post/test",
		SubjectCID:       "subject-cid",
		Value:            "spam",
		CreatedAt:        createdAt,
		ExpiresAt:        &expiresAt,
		UpstreamSequence: 19,
		Negated:          true,
		Signature:        []byte{1, 2, 3},
		RawCBOR:          []byte{0xa1, 0x01},
	}
	older := label
	older.CreatedAt = createdAt.Add(-time.Nanosecond)
	older.BatchPosition = 2
	second := label
	second.BatchPosition = 1
	// A distinct subject, so canonical deduplication does not collapse the
	// same-time pair; the tie is broken by row id.
	second.SubjectURI = label.SubjectURI + "2"
	other := label
	other.LabelerDID = "did:plc:other"
	other.BatchPosition = 3
	frame := Frame{Sequence: 100, ReceivedAt: receivedAt, Events: []Event{label, second, older, other}}
	if err := db.ApplyFrame(ctx, frame); err != nil {
		t.Fatal(err)
	}
	page, err := db.ListEvents(ctx, EventQuery{LabelerDID: label.LabelerDID, Limit: 1})
	if err != nil || len(page.Events) != 1 || page.NextBeforeID == 0 {
		t.Fatalf("first page = %+v, %v", page, err)
	}
	event := page.Events[0]
	if event.BatchPosition != 1 || event.Sequence != 100 || event.UpstreamSequence != 19 ||
		!event.Negated || event.SubjectCID != label.SubjectCID || !bytes.Equal(event.Signature, label.Signature) ||
		!bytes.Equal(event.RawCBOR, label.RawCBOR) ||
		!event.ReceivedAt.Equal(receivedAt) || event.ExpiresAt == nil || !event.ExpiresAt.Equal(expiresAt) {
		t.Fatalf("event fields did not round trip: %+v", event)
	}

	newer := label
	newer.CreatedAt = createdAt.Add(time.Nanosecond)
	if err := db.ApplyFrame(ctx, Frame{Sequence: 120, ReceivedAt: receivedAt, Events: []Event{newer}}); err != nil {
		t.Fatal(err)
	}
	next, err := db.ListEvents(ctx, EventQuery{LabelerDID: label.LabelerDID, BeforeID: page.NextBeforeID, Limit: 2})
	if err != nil || len(next.Events) != 2 || next.NextBeforeID != 0 {
		t.Fatalf("second page = %+v, %v", next, err)
	}
	if next.Events[0].BatchPosition != 0 || next.Events[1].BatchPosition != 2 {
		t.Fatalf("unstable descending order: %+v", next.Events)
	}
	_, err = db.ListEvents(ctx, EventQuery{LabelerDID: other.LabelerDID, BeforeID: page.NextBeforeID})
	if !errors.Is(err, ErrInvalidCursor) {
		t.Fatalf("other labeler's cursor error = %v", err)
	}
	state, err := db.State(ctx)
	if err != nil || state.Cursor != 120 || state.GapCount != 0 {
		t.Fatalf("normal sequence jump affected state: %+v, %v", state, err)
	}
}

// TestEventsOrderBeyondNanoseconds proves ordering and cursor pagination for
// fractional seconds longer than Go's nanosecond precision, which
// time.Parse truncates.
func TestEventsOrderBeyondNanoseconds(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	createdAt, err := time.Parse(time.RFC3339, "2026-11-28T03:00:00.123456789Z")
	if err != nil {
		t.Fatal(err)
	}
	events := make([]Event, 3)
	fractions := []string{"1234567891", "1234567890", "1234567892"}
	// Insert in scrambled order so row ids disagree with time order.
	order := []int{1, 0, 2}
	for position, index := range order {
		events[position] = Event{
			LabelerDID:    "did:plc:labeler",
			SubjectURI:    "did:plc:subject" + fractions[index][:10],
			Value:         fractions[index],
			BatchPosition: position,
			CreatedAt:     createdAt,
			CreatedKey:    testCreationKey(createdAt, fractions[index]),
		}
	}
	if err := db.ApplyFrame(ctx, Frame{Sequence: 1, ReceivedAt: createdAt, Events: events}); err != nil {
		t.Fatal(err)
	}
	page, err := db.ListEvents(ctx, EventQuery{LabelerDID: "did:plc:labeler", Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Events) != 2 || page.Events[0].Value != "1234567892" || page.Events[1].Value != "1234567891" ||
		page.NextBeforeID == 0 {
		t.Fatalf("sub-nanosecond order wrong: %+v", page)
	}
	rest, err := db.ListEvents(ctx, EventQuery{LabelerDID: "did:plc:labeler", BeforeID: page.NextBeforeID})
	if err != nil || len(rest.Events) != 1 || rest.Events[0].Value != "1234567890" || rest.NextBeforeID != 0 {
		t.Fatalf("sub-nanosecond cursor wrong: %+v, %v", rest, err)
	}
}

func TestRelayBindingRegistryAndGap(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	if err := db.BindRelay(ctx, "wss://relay.example"); err != nil {
		t.Fatal(err)
	}
	if err := db.BindRelay(ctx, "wss://relay.example"); err != nil {
		t.Fatal(err)
	}
	if err := db.BindRelay(ctx, "wss://other.example"); !errors.Is(err, ErrRelayMismatch) {
		t.Fatalf("relay mismatch error = %v", err)
	}

	updatedAt := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	upstreamSeq := int64(21)
	labeler := Labeler{
		DID: "did:plc:labeler", Endpoint: "https://labeler.example", Enabled: true,
		CreatedAt: updatedAt, UpdatedAt: updatedAt, Source: "manual",
		LastUpstreamSeq: &upstreamSeq, Declarations: []string{"app.bsky.feed.post"},
	}
	if err := db.UpsertLabelers(ctx, []Labeler{labeler}); err != nil {
		t.Fatal(err)
	}
	gap := Gap{FromSequence: 10, ToSequence: 20, Reason: "OutdatedCursor", DetectedAt: updatedAt}
	updated := labeler
	updated.Enabled = false
	updated.UpdatedAt = updatedAt.Add(time.Minute)
	err := db.ApplyFrame(ctx, Frame{
		Sequence: 21, ReceivedAt: updated.UpdatedAt, Labelers: []Labeler{updated}, Gaps: []Gap{gap},
		Service: &Service{LabelerDID: labeler.DID, Operation: "update", Record: []byte{0xa0}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.RecordGap(ctx, gap); err != nil {
		t.Fatal(err)
	}
	if err := db.UpsertLabelers(ctx, []Labeler{labeler}); err != nil {
		t.Fatal(err)
	}

	page, err := db.ListLabelers(ctx, LabelerQuery{})
	if err != nil || len(page.Labelers) != 1 {
		t.Fatalf("registry = %+v, %v", page, err)
	}
	saved := page.Labelers[0]
	if saved.Enabled || saved.Endpoint != labeler.Endpoint || saved.Source != labeler.Source ||
		saved.LastUpstreamSeq == nil || *saved.LastUpstreamSeq != upstreamSeq ||
		len(saved.Declarations) != 1 || saved.Declarations[0] != labeler.Declarations[0] {
		t.Fatalf("unexpected registry entry after stale upsert: %+v", saved)
	}
	state, err := db.State(ctx)
	if err != nil || state.Cursor != 21 || state.GapCount != 1 || state.QuarantineCount != 0 ||
		state.LastGap == nil || *state.LastGap != gap {
		t.Fatalf("unexpected gap state: %+v, %v", state, err)
	}
}

func TestReplaceRegistryMirrorsSnapshot(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	stale := Labeler{DID: "did:plc:stale", Endpoint: "https://stale.example", Enabled: true}
	updatedAt := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	current := Labeler{
		DID: "did:plc:current", Endpoint: "https://current.example", Source: "relay",
		Enabled: true, CreatedAt: updatedAt, UpdatedAt: updatedAt,
		Declarations: []string{"app.bsky.labeler.service"},
	}
	if err := db.UpsertLabelers(ctx, []Labeler{stale, current}); err != nil {
		t.Fatal(err)
	}

	newer := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	updated := current
	updated.Endpoint = "https://moved.example"
	updated.UpdatedAt = newer
	joined := Labeler{DID: "did:plc:joined", Enabled: false, UpdatedAt: newer}
	if err := db.ReplaceRegistry(ctx, []Labeler{updated, joined}, nil); err != nil {
		t.Fatal(err)
	}
	labelers, err := db.ListLabelers(ctx, LabelerQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if len(labelers.Labelers) != 2 || labelers.Labelers[0].DID != "did:plc:current" || labelers.Labelers[1].DID != "did:plc:joined" {
		t.Fatalf("snapshot did not replace the registry: %+v", labelers)
	}
	saved := labelers.Labelers[0]
	if saved.Endpoint != updated.Endpoint || !saved.UpdatedAt.Equal(newer) ||
		len(saved.Declarations) != 1 || saved.Declarations[0] != "app.bsky.labeler.service" {
		t.Fatalf("current labeler did not round trip: %+v", saved)
	}

	// A rejected snapshot must leave the applied snapshot untouched.
	broken := Labeler{DID: "", UpdatedAt: newer.Add(time.Hour)}
	if err := db.ReplaceRegistry(ctx, []Labeler{broken}, nil); err == nil {
		t.Fatal("expected empty DID to reject the snapshot")
	}
	labelers, err = db.ListLabelers(ctx, LabelerQuery{})
	if err != nil || len(labelers.Labelers) != 2 || labelers.Labelers[0].Endpoint != updated.Endpoint {
		t.Fatalf("failed snapshot changed the registry: %+v, %v", labelers, err)
	}
}

// TestReplaceRegistryTombstonesAndIsolation checks that a snapshot's removals
// are remembered (so historical stream declarations cannot resurrect them),
// that isolated invalid entries keep their last known good row, and that
// relisting clears the tombstone.
func TestReplaceRegistryTombstonesAndIsolation(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	kept := Labeler{DID: "did:plc:kept", Enabled: true}
	gone := Labeler{DID: "did:plc:gone", Enabled: true}
	invalidDID := Labeler{DID: "did:plc:invalid", Enabled: true}
	if err := db.UpsertLabelers(ctx, []Labeler{kept, gone, invalidDID}); err != nil {
		t.Fatal(err)
	}

	// did:plc:invalid's entry cannot be converted, but the relay still
	// lists it: its row is retained and the raw entry recorded.
	if err := db.ReplaceRegistry(ctx, []Labeler{kept}, []InvalidRegistryEntry{{
		DID: "did:plc:invalid", Reason: "registry entry DID \"did:plc:invalid\" is invalid",
		Raw: []byte(`{"did":"did:plc:invalid","enabled":true}`),
	}}); err != nil {
		t.Fatal(err)
	}
	labelers, err := db.ListLabelers(ctx, LabelerQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if len(labelers.Labelers) != 2 || labelers.Labelers[0].DID != "did:plc:invalid" ||
		labelers.Labelers[1].DID != "did:plc:kept" {
		t.Fatalf("snapshot did not delist and retain the right rows: %+v", labelers)
	}
	delisted, err := db.ListDelistedLabelers(ctx)
	if err != nil || len(delisted) != 1 || delisted[0].DID != "did:plc:gone" || delisted[0].DelistedAt.IsZero() {
		t.Fatalf("tombstones = %+v, %v", delisted, err)
	}
	rejected, err := db.ListRejectedRegistryEntries(ctx)
	if err != nil || len(rejected) != 1 || rejected[0].DID != "did:plc:invalid" ||
		!bytes.Contains(rejected[0].Raw, []byte("did:plc:invalid")) {
		t.Fatalf("rejected entries = %+v, %v", rejected, err)
	}

	// A service declaration cannot resurrect the delisted labeler.
	if err := db.ApplyFrame(ctx, Frame{
		Sequence: 5, ReceivedAt: time.Now(),
		Service: &Service{LabelerDID: "did:plc:gone", Operation: "create", Collection: "app.bsky.labeler.service"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, found, err := db.GetLabeler(ctx, "did:plc:gone"); err != nil || found {
		t.Fatalf("delisted labeler resurrected: %v, %v", found, err)
	}

	// Relisting clears the tombstone and restores the row; the second
	// snapshot drops did:plc:invalid, which is then tombstoned itself.
	if err := db.ReplaceRegistry(ctx, []Labeler{kept, {DID: "did:plc:gone", Enabled: true}}, nil); err != nil {
		t.Fatal(err)
	}
	delisted, err = db.ListDelistedLabelers(ctx)
	if err != nil || len(delisted) != 1 || delisted[0].DID != "did:plc:invalid" {
		t.Fatalf("relisting did not manage tombstones: %+v, %v", delisted, err)
	}
	if _, found, err := db.GetLabeler(ctx, "did:plc:gone"); err != nil || !found {
		t.Fatalf("relisted labeler missing: %v, %v", found, err)
	}
}

func TestListLabelersPagesByDID(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	createdAt := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	entries := []Labeler{
		{DID: "did:plc:apple", Enabled: true, CreatedAt: createdAt},
		{DID: "did:plc:banana", Enabled: true, CreatedAt: createdAt},
		{DID: "did:plc:cherry", Enabled: false, CreatedAt: createdAt},
	}
	if err := db.UpsertLabelers(ctx, entries); err != nil {
		t.Fatal(err)
	}

	first, err := db.ListLabelers(ctx, LabelerQuery{Limit: 2})
	if err != nil || len(first.Labelers) != 2 || first.Labelers[0].DID != "did:plc:apple" ||
		first.Labelers[1].DID != "did:plc:banana" || first.NextDID != "did:plc:banana" {
		t.Fatalf("first labeler page = %+v, %v", first, err)
	}
	second, err := db.ListLabelers(ctx, LabelerQuery{AfterDID: first.NextDID, Limit: 2})
	if err != nil || len(second.Labelers) != 1 || second.Labelers[0].DID != "did:plc:cherry" || second.NextDID != "" {
		t.Fatalf("second labeler page = %+v, %v", second, err)
	}
	if _, err := db.ListLabelers(ctx, LabelerQuery{Limit: 201}); !errors.Is(err, ErrInvalidLimit) {
		t.Fatalf("oversized limit error = %v", err)
	}

	found, ok, err := db.GetLabeler(ctx, "did:plc:banana")
	if err != nil || !ok || found.DID != "did:plc:banana" || !found.CreatedAt.Equal(createdAt) {
		t.Fatalf("GetLabeler = %+v, %v, %v", found, ok, err)
	}
	if _, ok, err := db.GetLabeler(ctx, "did:plc:missing"); err != nil || ok {
		t.Fatalf("missing labeler = ok %v, err %v", ok, err)
	}
}

func TestServiceEventsStoreDeclarationsVerbatim(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	receivedAt := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	declaration := []byte{0xa2, 0x61, 'z', 0x01, 0x61, 'a', 0x02}
	if err := db.ApplyFrame(ctx, Frame{
		Sequence: 7, ReceivedAt: receivedAt,
		Service: &Service{LabelerDID: "did:plc:labeler", Operation: "create",
			Collection: "app.bsky.labeler.service", Record: declaration},
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.ApplyFrame(ctx, Frame{
		Sequence: 8, ReceivedAt: receivedAt.Add(time.Minute),
		Service: &Service{LabelerDID: "did:plc:labeler", Operation: "delete",
			Collection: "app.bsky.labeler.service"},
	}); err != nil {
		t.Fatal(err)
	}

	events, err := db.ListServiceEvents(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 {
		t.Fatalf("service events = %+v", events)
	}
	create, remove := events[0], events[1]
	if create.Sequence != 7 || create.Operation != "create" || !bytes.Equal(create.Record, declaration) ||
		!create.ReceivedAt.Equal(receivedAt) {
		t.Fatalf("declaration record changed in storage: %+v", create)
	}
	if remove.Sequence != 8 || remove.Operation != "delete" || remove.Record != nil {
		t.Fatalf("delete operation did not drop the record: %+v", remove)
	}
}

// TestServiceFrameDiscoversLabeler checks that a standalone declaration
// promptly makes an unknown labeler discoverable with stream provenance.
func TestServiceFrameDiscoversLabeler(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	if err := db.ApplyFrame(ctx, Frame{
		Sequence: 7, ReceivedAt: time.Now(),
		Service: &Service{LabelerDID: "did:plc:new", Operation: "create",
			Collection: "town.delve.labeler.service"},
	}); err != nil {
		t.Fatal(err)
	}
	labeler, found, err := db.GetLabeler(ctx, "did:plc:new")
	if err != nil || !found {
		t.Fatalf("declaration did not discover the labeler: %v, %v", found, err)
	}
	if !labeler.Enabled || labeler.Source != "stream" || labeler.Endpoint != "" ||
		len(labeler.Declarations) != 1 || labeler.Declarations[0] != "town.delve.labeler.service" {
		t.Fatalf("discovered labeler = %+v", labeler)
	}
}

// TestQuarantineFrameIsAtomicAndIdempotent checks cursor/gap atomicity and
// replay-safety for quarantined frames.
func TestQuarantineFrameIsAtomicAndIdempotent(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	receivedAt := time.Now()
	gap := Gap{FromSequence: 0, ToSequence: 12, Reason: "RetainedButSkipped", DetectedAt: receivedAt}
	quarantine := Quarantine{
		Sequence: 12, Reason: "MalformedTimestamp: label 1 has a malformed creation timestamp \"28 Nov 2026\"",
		Raw: []byte{0xa2, 0x63, 's', 'e', 'q', 0x0c}, ReceivedAt: receivedAt, Gaps: []Gap{gap},
	}
	if err := db.QuarantineFrame(ctx, quarantine); err != nil {
		t.Fatal(err)
	}
	// A replay of the same sequence is a no-op.
	if err := db.QuarantineFrame(ctx, quarantine); err != nil {
		t.Fatal(err)
	}
	state, err := db.State(ctx)
	if err != nil || state.Cursor != 12 || state.GapCount != 1 || state.QuarantineCount != 1 {
		t.Fatalf("state after quarantine = %+v, %v", state, err)
	}
	frames, err := db.ListQuarantinedFrames(ctx)
	if err != nil || len(frames) != 1 || frames[0].Sequence != 12 ||
		!bytes.Equal(frames[0].Raw, quarantine.Raw) || frames[0].Reason != quarantine.Reason ||
		frames[0].ReceivedAt.IsZero() {
		t.Fatalf("quarantined frames = %+v, %v", frames, err)
	}
	// The quarantined sequence must not block later frames.
	if err := db.ApplyFrame(ctx, Frame{Sequence: 13, ReceivedAt: receivedAt, Events: []Event{{
		LabelerDID: "did:plc:labeler", SubjectURI: "did:plc:subject", Value: "spam", CreatedAt: receivedAt,
	}}}); err != nil {
		t.Fatal(err)
	}
	state, err = db.State(ctx)
	if err != nil || state.Cursor != 13 {
		t.Fatalf("cursor did not continue past quarantine: %+v, %v", state, err)
	}
}

// TestRelayAndOriginEventsDedupCanonically checks the overlap rule: the same
// label delivered by the relay and by the labeler's own stream is one row,
// whichever channel arrived first; relay sequence numbers are never
// synthesized for backfilled rows.
func TestRelayAndOriginEventsDedupCanonically(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	if err := db.UpsertOrigins(ctx, []Origin{{DID: "did:plc:labeler"}}); err != nil {
		t.Fatal(err)
	}
	createdAt := time.Date(2026, 11, 28, 3, 0, 0, 0, time.UTC)
	relayEvent := Event{
		Sequence: 500, UpstreamSequence: 90, BatchPosition: 0, LabelerDID: "did:plc:labeler",
		SubjectURI: "did:plc:subject", SubjectCID: "bafyrei", Value: "spam", Negated: true,
		CreatedAt: createdAt, Signature: []byte{9, 9}, ReceivedAt: createdAt,
	}
	if err := db.ApplyFrame(ctx, Frame{Sequence: 500, ReceivedAt: createdAt, Events: []Event{relayEvent}}); err != nil {
		t.Fatal(err)
	}

	// The origin's copy sits at a different position and sequence; only the
	// canonical label identity may match.
	originEvent := Event{
		UpstreamSequence: 90, BatchPosition: 3, LabelerDID: "did:plc:labeler",
		SubjectURI: "did:plc:subject", SubjectCID: "bafyrei", Value: "spam", Negated: true,
		CreatedAt: createdAt, ReceivedAt: createdAt,
	}
	applied, duplicated, err := db.ApplyOriginFrame(ctx, OriginFrame{
		DID: "did:plc:labeler", Seq: 90, Events: []Event{originEvent}, ReceivedAt: createdAt,
	})
	if err != nil || applied != 0 || duplicated != 1 {
		t.Fatalf("origin overlap = applied %d, duplicated %d, err %v", applied, duplicated, err)
	}

	// Now the reverse: the origin writes first, a relay frame follows.
	originOnly := originEvent
	originOnly.SubjectURI = "did:plc:other-subject"
	originOnly.UpstreamSequence = 91
	if _, _, err := db.ApplyOriginFrame(ctx, OriginFrame{
		DID: "did:plc:labeler", Seq: 91, Events: []Event{originOnly}, ReceivedAt: createdAt,
	}); err != nil {
		t.Fatal(err)
	}
	relayDup := originOnly
	relayDup.Sequence = 501
	relayDup.UpstreamSequence = 77 // the relay may attribute a different upstream sequence
	relayDup.BatchPosition = 2
	if err := db.ApplyFrame(ctx, Frame{Sequence: 501, ReceivedAt: createdAt, Events: []Event{relayDup}}); err != nil {
		t.Fatalf("relay frame hit a constraint instead of deduplicating: %v", err)
	}

	page, err := db.ListEvents(ctx, EventQuery{LabelerDID: "did:plc:labeler", Limit: 10})
	if err != nil || len(page.Events) != 2 {
		t.Fatalf("canonical dedup left %d rows: %+v, %v", len(page.Events), page, err)
	}
	for _, event := range page.Events {
		if event.Sequence != 0 && event.SubjectURI != "did:plc:subject" {
			t.Fatalf("relay row lost its relay sequence: %+v", event)
		}
	}
	origin, found, err := db.GetOrigin(ctx, "did:plc:labeler")
	if err != nil || !found || origin.LabelsApplied != 1 || origin.LabelsDuplicated != 1 ||
		origin.Cursor != 91 || origin.EarliestSeq == nil || *origin.EarliestSeq != 90 ||
		origin.LatestSeq == nil || *origin.LatestSeq != 91 {
		t.Fatalf("origin coverage = %+v, %v", origin, err)
	}

	// A replayed origin message is a no-op.
	applied, duplicated, err = db.ApplyOriginFrame(ctx, OriginFrame{
		DID: "did:plc:labeler", Seq: 90, Events: []Event{originEvent}, ReceivedAt: createdAt,
	})
	if err != nil || applied != 0 || duplicated != 0 {
		t.Fatalf("replayed origin message = applied %d, duplicated %d, err %v", applied, duplicated, err)
	}
}

// TestApplyOriginFrameRejectsAndResumes checks that a deterministically
// malformed origin message advances the durable cursor with an honest count
// instead of poisoning replay.
func TestApplyOriginFrameRejectsAndResumes(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	if err := db.UpsertOrigins(ctx, []Origin{{DID: "did:plc:labeler"}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.ApplyOriginFrame(ctx, OriginFrame{
		DID: "did:plc:labeler", Seq: 4, ReceivedAt: time.Now(),
		RejectedReason: "UndecodableLabel: label 0 in origin message 4: bad CBOR",
	}); err != nil {
		t.Fatal(err)
	}
	origin, found, err := db.GetOrigin(ctx, "did:plc:labeler")
	if err != nil || !found || origin.Cursor != 4 || origin.RejectedMessages != 1 ||
		origin.LastError == "" || origin.LabelsApplied != 0 {
		t.Fatalf("rejected origin message not recorded: %+v, %v", origin, err)
	}
	if err := db.MarkOriginResult(ctx, "did:plc:labeler", OriginOutcome{
		Status: OriginQuiet, Attempts: 0,
	}); err != nil {
		t.Fatal(err)
	}
	origin, _, err = db.GetOrigin(ctx, "did:plc:labeler")
	if err != nil || origin.Status != OriginQuiet || origin.LastAttemptAt.IsZero() {
		t.Fatalf("visit result not recorded: %+v, %v", origin, err)
	}
}

// TestOriginsPageAndDiscoveryProvenance checks origin discovery from the
// registry and from declarations, and the paged listing used by the API.
func TestOriginsPageAndDiscoveryProvenance(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	if err := db.UpsertOrigins(ctx, []Origin{
		{DID: "did:plc:apple", Endpoint: "https://apple.example"},
		{DID: "did:plc:banana"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.UpsertDeclaredOrigins(ctx, []string{"did:plc:cherry", "did:plc:apple"}); err != nil {
		t.Fatal(err)
	}

	first, err := db.ListOrigins(ctx, OriginQuery{Limit: 2})
	if err != nil || len(first.Origins) != 2 || first.Origins[0].DID != "did:plc:apple" ||
		first.Origins[1].DID != "did:plc:banana" || first.NextDID != "did:plc:banana" {
		t.Fatalf("first origin page = %+v, %v", first, err)
	}
	second, err := db.ListOrigins(ctx, OriginQuery{AfterDID: first.NextDID, Limit: 2})
	if err != nil || len(second.Origins) != 1 || second.Origins[0].DID != "did:plc:cherry" ||
		second.NextDID != "" {
		t.Fatalf("second origin page = %+v, %v", second, err)
	}
	apple, _, err := db.GetOrigin(ctx, "did:plc:apple")
	if err != nil || apple.Endpoint != "https://apple.example" || apple.EndpointSource != "registry" ||
		apple.DiscoverySource != "registry" || apple.Status != OriginPending || apple.DiscoveredAt.IsZero() {
		t.Fatalf("apple origin = %+v, %v", apple, err)
	}
	banana, _, err := db.GetOrigin(ctx, "did:plc:banana")
	if err != nil || banana.Endpoint != "" || banana.EndpointSource != "" {
		t.Fatalf("banana origin = %+v, %v", banana, err)
	}
	cherry, _, err := db.GetOrigin(ctx, "did:plc:cherry")
	if err != nil || cherry.DiscoverySource != "declaration" {
		t.Fatalf("cherry origin = %+v, %v", cherry, err)
	}

	// A registry hint refresh does not clobber a verified DID-document
	// endpoint, but does update an unverified one.
	if err := db.MarkOriginResult(ctx, "did:plc:apple", OriginOutcome{
		Status: OriginQuiet, Attempts: 0,
		ResolvedEndpoint: "https://verified.example", ResolvedSource: "didDocument",
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.UpsertOrigins(ctx, []Origin{{DID: "did:plc:apple", Endpoint: "https://stale.example"}}); err != nil {
		t.Fatal(err)
	}
	apple, _, err = db.GetOrigin(ctx, "did:plc:apple")
	if err != nil || apple.Endpoint != "https://verified.example" || apple.EndpointSource != "didDocument" {
		t.Fatalf("registry hint clobbered verified endpoint: %+v, %v", apple, err)
	}
	if err := db.UpsertOrigins(ctx, []Origin{{DID: "did:plc:banana", Endpoint: "https://fresh.example"}}); err != nil {
		t.Fatal(err)
	}
	banana, _, err = db.GetOrigin(ctx, "did:plc:banana")
	if err != nil || banana.Endpoint != "https://fresh.example" || banana.EndpointSource != "registry" {
		t.Fatalf("registry hint not refreshed: %+v, %v", banana, err)
	}
}

// TestUpgradeFromV1 checks the real upgrade path: a database at migration v1
// with rows keeps its events, gains backfilled creation keys consistent with
// fresh rows, and continues at v2/v3 semantics.
func TestUpgradeFromV1(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "upgrade.db")
	db, err := sqlOpen(path)
	if err != nil {
		t.Fatal(err)
	}
	migrations, err := fs.Sub(migrationFiles, "migrations")
	if err != nil {
		t.Fatal(err)
	}
	provider, err := goose.NewProvider(goose.DialectSQLite3, db, migrations)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.UpTo(ctx, 1); err != nil {
		t.Fatal(err)
	}
	createdAt := "2026-01-01T12:00:00.500000000Z"
	const oldPost = "at://did:plc:old-b/app.bsky.feed.post/one"
	for i, uri := range []string{"did:plc:old-a", oldPost} {
		if _, err := db.ExecContext(ctx, `
			INSERT INTO label_events (sequence, upstream_sequence, batch_position, labeler_did,
				subject_uri, subject_cid, value, negated, created_at, expires_at, received_at, signature)
			VALUES (?, ?, ?, 'did:plc:labeler', ?, '', 'old', 0, ?, NULL, '2026-01-01T13:00:00.000000000Z', NULL)`,
			100+i, int64(10+i), i, uri, createdAt); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	upgraded := openTestStore(t, path)
	due, err := upgraded.DuePosts(ctx, time.Now(), 10)
	if err != nil || len(due) != 1 || due[0] != oldPost {
		t.Fatalf("upgrade lost historical post: %v %v", due, err)
	}
	page, err := upgraded.ListEvents(ctx, EventQuery{LabelerDID: "did:plc:labeler", Limit: 10})
	if err != nil || len(page.Events) != 2 {
		t.Fatalf("upgraded rows = %+v, %v", page, err)
	}
	if page.Events[0].RawCBOR != nil || page.Events[0].ExpiresAt != nil {
		t.Fatalf("upgrade invented fidelity data: %+v", page.Events[0])
	}

	// A fresh sub-nanosecond row must order against the upgraded rows through
	// the backfilled key: same second, fraction beyond the ninth digit.
	createdAtTime, err := time.Parse(time.RFC3339, "2026-01-01T12:00:00.5000000005Z")
	if err != nil {
		t.Fatal(err)
	}
	if err := upgraded.ApplyFrame(ctx, Frame{Sequence: 200, ReceivedAt: time.Now(), Events: []Event{{
		LabelerDID: "did:plc:labeler", SubjectURI: "did:plc:old-c", Value: "new",
		CreatedAt: createdAtTime, CreatedKey: testCreationKey(createdAtTime, "5000000005"),
	}}}); err != nil {
		t.Fatal(err)
	}
	page, err = upgraded.ListEvents(ctx, EventQuery{LabelerDID: "did:plc:labeler", Limit: 10})
	if err != nil || len(page.Events) != 3 || page.Events[0].Value != "new" {
		t.Fatalf("upgraded ordering wrong: %+v, %v", page, err)
	}

	// Canonical dedup applies to upgraded rows too.
	dup := Event{
		Sequence: 201, UpstreamSequence: 10, BatchPosition: 0, LabelerDID: "did:plc:labeler",
		SubjectURI: "did:plc:old-a", SubjectCID: "", Value: "old", Negated: false,
		CreatedAt: time.Date(2026, 1, 1, 12, 0, 0, 500000000, time.UTC),
	}
	if err := upgraded.ApplyFrame(ctx, Frame{Sequence: 201, ReceivedAt: time.Now(), Events: []Event{dup}}); err != nil {
		t.Fatalf("canonical dup against upgraded row was not deduplicated: %v", err)
	}
	page, err = upgraded.ListEvents(ctx, EventQuery{LabelerDID: "did:plc:labeler", Limit: 10})
	if err != nil || len(page.Events) != 3 {
		t.Fatalf("dedup against upgraded rows failed: %+v, %v", page, err)
	}

	// Backfill machinery works on the upgraded database.
	if err := upgraded.UpsertOrigins(ctx, []Origin{{DID: "did:plc:labeler"}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := upgraded.ApplyOriginFrame(ctx, OriginFrame{
		DID: "did:plc:labeler", Seq: 1, ReceivedAt: time.Now(),
		Events: []Event{{
			UpstreamSequence: 1, BatchPosition: 0, LabelerDID: "did:plc:labeler",
			SubjectURI: "did:plc:origin-subject", Value: "origin",
			CreatedAt: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC),
		}},
	}); err != nil {
		t.Fatal(err)
	}
	page, err = upgraded.ListEvents(ctx, EventQuery{LabelerDID: "did:plc:labeler", Limit: 10})
	if err != nil || len(page.Events) != 4 {
		t.Fatalf("backfilled row on upgraded database wrong: %+v, %v", page, err)
	}
	// The backfilled row sorts first (newest) and carries no relay sequence.
	if page.Events[0].Value != "origin" || page.Events[0].Sequence != 0 ||
		page.Events[0].UpstreamSequence != 1 {
		t.Fatalf("backfilled row wrong: %+v", page.Events[0])
	}
	for _, event := range page.Events[1:] {
		if event.Sequence == 0 {
			t.Fatalf("relay rows lost their sequence: %+v", event)
		}
	}
}

func TestOriginsRequireDIDs(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	if err := db.UpsertOrigins(ctx, []Origin{{DID: ""}}); err == nil {
		t.Fatal("expected empty DID to be rejected")
	}
	if err := db.UpsertDeclaredOrigins(ctx, []string{""}); err == nil {
		t.Fatal("expected empty declared DID to be rejected")
	}
	if _, _, err := db.ApplyOriginFrame(ctx, OriginFrame{DID: "", Seq: 1, RejectedReason: "x"}); err == nil {
		t.Fatal("expected empty origin DID to be rejected")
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
	if strings.ToLower(journalMode) != "wal" || synchronous != 1 || tempStore != 2 {
		t.Fatalf("pragmas = journal_mode=%q synchronous=%d temp_store=%d, want wal/1/2",
			journalMode, synchronous, tempStore)
	}
}

func TestCompactStorageAndOmitRawCBOR(t *testing.T) {
	ctx := context.Background()
	db, err := OpenWithOptions(ctx, ":memory:", Options{
		CacheSizeMB:  16,
		StoreRawCBOR: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	now := time.Date(2026, 5, 1, 12, 0, 0, 250000000, time.UTC)
	if err := db.ApplyFrame(ctx, Frame{
		Sequence:   1,
		ReceivedAt: now,
		Events: []Event{{
			UpstreamSequence: 10,
			BatchPosition:    0,
			LabelerDID:       "did:plc:compact",
			SubjectURI:       "did:plc:target",
			Value:            "spam",
			CreatedAt:        now,
			RawCBOR:          []byte{0xa1, 0x61, 'a', 0x01},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	page, err := db.ListEvents(ctx, EventQuery{LabelerDID: "did:plc:compact", Limit: 10})
	if err != nil || len(page.Events) != 1 {
		t.Fatalf("events = %+v, err = %v", page, err)
	}
	if page.Events[0].RawCBOR != nil {
		t.Fatalf("expected nil RawCBOR when StoreRawCBOR is false, got %x", page.Events[0].RawCBOR)
	}
	if page.Events[0].LabelerDID != "did:plc:compact" {
		t.Fatalf("labeler DID = %q", page.Events[0].LabelerDID)
	}
}

func TestApplyOriginFramesBatch(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	const did = "did:plc:batchorigin"
	if err := db.UpsertOrigins(ctx, []Origin{{DID: did}}); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	applied, dup, err := db.ApplyOriginFrames(ctx, []OriginFrame{
		{
			DID: did, Seq: 1, ReceivedAt: now,
			Events: []Event{{
				UpstreamSequence: 1, LabelerDID: did, SubjectURI: "did:plc:s1",
				Value: "a", CreatedAt: now,
			}},
		},
		{
			DID: did, Seq: 2, ReceivedAt: now.Add(time.Second),
			RejectedReason: "LabelSrcMismatch: bad",
		},
		{
			// Duplicate of seq 1's canonical label + a fresh label.
			DID: did, Seq: 3, ReceivedAt: now.Add(2 * time.Second),
			Events: []Event{
				{
					UpstreamSequence: 3, LabelerDID: did, SubjectURI: "did:plc:s1",
					Value: "a", CreatedAt: now,
				},
				{
					UpstreamSequence: 3, LabelerDID: did, SubjectURI: "did:plc:s2",
					Value: "b", CreatedAt: now.Add(time.Second),
				},
			},
		},
		{
			// Replay within the same batch (seq <= 3) must be skipped.
			DID: did, Seq: 2, ReceivedAt: now.Add(3 * time.Second),
			Events: []Event{{
				UpstreamSequence: 2, LabelerDID: did, SubjectURI: "did:plc:s3",
				Value: "c", CreatedAt: now.Add(2 * time.Second),
			}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if applied != 2 || dup != 1 {
		t.Fatalf("batch applied=%d dup=%d, want 2/1", applied, dup)
	}
	origin, ok, err := db.GetOrigin(ctx, did)
	if err != nil || !ok {
		t.Fatalf("get origin = %+v, %v, %v", origin, ok, err)
	}
	if origin.Cursor != 3 || *origin.EarliestSeq != 1 || *origin.LatestSeq != 3 ||
		origin.LabelsApplied != 2 || origin.LabelsDuplicated != 1 || origin.RejectedMessages != 1 ||
		origin.LastError != "" {
		t.Fatalf("origin state = %+v", origin)
	}
}

func openTestStore(t *testing.T, path string) *Store {
	t.Helper()
	db, err := Open(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func sqlOpen(path string) (*sql.DB, error) {
	return sql.Open("sqlite", path)
}
