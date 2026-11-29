package app

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"

	"github.com/bluesky-social/indigo/api/atproto"
	"pgregory.net/rapid"

	"labelview/internal/relay"
	"labelview/internal/store"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestSinkLabelsAndServiceValidationProperty(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		ctx := context.Background()
		db, err := store.Open(ctx, ":memory:")
		if err != nil {
			rt.Fatal(err)
		}
		defer func() { _ = db.Close() }()

		inventory := []string{"app.bsky.labeler.service"}
		ingest := sink{store: db, collections: inventory, logger: quietLogger()}

		// Fresh DB must return nil cursor.
		if c, err := ingest.Cursor(ctx); err != nil || c != nil {
			rt.Fatalf("fresh Cursor = %v, %v", c, err)
		}

		var wantCursor int64
		var wantQuarantined int64
		steps := rapid.IntRange(1, 15).Draw(rt, "steps")
		for step := range steps {
			seq := wantCursor + 1
			kind := rapid.SampledFrom([]string{
				"labels_ok", "labels_bad_did", "labels_src_mismatch", "labels_bad_ts",
				"labels_reject_reason", "service_ok", "service_other_col", "service_delete", "service_bad_did",
			}).Draw(rt, fmt.Sprintf("s%d.kind", step))

			switch kind {
			case "labels_ok":
				n := rapid.IntRange(1, 3).Draw(rt, fmt.Sprintf("s%d.n", step))
				labels := make([]*atproto.LabelDefs_Label, n)
				raws := make([][]byte, n)
				for i := range n {
					labels[i] = &atproto.LabelDefs_Label{
						Src: "did:plc:labeler",
						Uri: fmt.Sprintf("did:plc:subj-%d-%d", step, i),
						Val: "spam",
						Cts: fmt.Sprintf("2026-11-28T03:00:%02d.123456789%dZ", step%60, i+1),
					}
					raws[i] = []byte(fmt.Sprintf("raw-%d-%d", step, i))
				}
				err := ingest.ApplyLabels(ctx, relay.Labels{
					Seq: seq, UpstreamSeq: seq * 10, Src: "did:plc:labeler",
					Labels: labels, RawLabels: raws, Raw: []byte("batch"),
				})
				if err != nil {
					rt.Fatalf("valid ApplyLabels failed: %v", err)
				}
				wantCursor = seq

			case "labels_bad_did", "labels_src_mismatch", "labels_bad_ts", "labels_reject_reason":
				batch := relay.Labels{
					Seq: seq, UpstreamSeq: seq * 10, Src: "did:plc:labeler",
					Raw:       []byte("bad-batch"),
					RawLabels: [][]byte{[]byte("raw")},
					Labels: []*atproto.LabelDefs_Label{{
						Src: "did:plc:labeler", Uri: "did:plc:subj", Val: "spam",
						Cts: "2026-11-28T03:00:00Z",
					}},
				}
				switch kind {
				case "labels_bad_did":
					batch.Src = "not-a-did"
				case "labels_src_mismatch":
					batch.Labels[0].Src = "did:plc:impostor"
				case "labels_bad_ts":
					batch.Labels[0].Cts = "not-a-timestamp"
				case "labels_reject_reason":
					batch.RejectReason = "UndecodableLabel: corrupt"
				}
				err := ingest.ApplyLabels(ctx, batch)
				var rejected *relay.RejectedFrame
				if !errors.As(err, &rejected) || rejected.Reason == "" {
					rt.Fatalf("%s expected *RejectedFrame, got %v", kind, err)
				}
				// Cursor must NOT advance before quarantine.
				st, _ := db.State(ctx)
				if st.Cursor != wantCursor {
					rt.Fatalf("rejected batch advanced cursor from %d to %d", wantCursor, st.Cursor)
				}
				if err := ingest.Quarantine(ctx, relay.Quarantined{
					Seq: seq, Raw: batch.Raw, Reason: rejected.Reason,
				}); err != nil {
					rt.Fatalf("Quarantine: %v", err)
				}
				wantCursor = seq
				wantQuarantined++

			case "service_ok", "service_other_col", "service_delete":
				did := fmt.Sprintf("did:plc:svc%d", step)
				op := "create"
				col := "app.bsky.labeler.service"
				rec := []byte{0xa0}
				if kind == "service_other_col" {
					col = "com.example.other"
				}
				if kind == "service_delete" {
					op = "delete"
					rec = nil
				}
				err := ingest.ApplyService(ctx, relay.Service{
					Seq: seq, Src: did, Op: op, Collection: col, Record: rec,
				})
				if err != nil {
					rt.Fatalf("ApplyService(%s): %v", kind, err)
				}
				wantCursor = seq
				_, found, err := db.GetOrigin(ctx, did)
				if err != nil {
					rt.Fatal(err)
				}
				wantOrigin := kind == "service_ok"
				if found != wantOrigin {
					rt.Fatalf("%s origin found=%v, want %v", kind, found, wantOrigin)
				}

			case "service_bad_did":
				err := ingest.ApplyService(ctx, relay.Service{Seq: seq, Src: "bad-did", Op: "delete"})
				var rejected *relay.RejectedFrame
				if !errors.As(err, &rejected) {
					rt.Fatalf("service_bad_did expected *RejectedFrame, got %v", err)
				}
			}

			st, err := db.State(ctx)
			if err != nil {
				rt.Fatal(err)
			}
			if st.Cursor != wantCursor || st.QuarantineCount != wantQuarantined {
				rt.Fatalf("state = %+v, want cursor=%d quarantined=%d", st, wantCursor, wantQuarantined)
			}
		}
	})
}

func TestSinkReplaceRegistryIsolationProperty(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		ctx := context.Background()
		db, err := store.Open(ctx, ":memory:")
		if err != nil {
			rt.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		ingest := sink{store: db, collections: []string{"app.bsky.labeler.service"}, logger: quietLogger()}

		nEntries := rapid.IntRange(1, 8).Draw(rt, "nEntries")
		var snap relay.RegistrySnapshot
		wantValid := 0
		wantInvalid := 0
		for i := range nEntries {
			kind := rapid.SampledFrom([]string{"valid", "bad_dates", "bad_did", "pre_invalid"}).Draw(rt, fmt.Sprintf("e%d", i))
			switch kind {
			case "valid":
				did := fmt.Sprintf("did:plc:good%d", i)
				snap.Entries = append(snap.Entries, relay.RegistryEntry{
					Labeler: relay.Labeler{
						DID: did, Enabled: true, CreatedAt: "2026-01-01T00:00:00Z", UpdatedAt: "2026-01-02T00:00:00Z",
					},
					Raw: []byte(fmt.Sprintf(`{"did":%q}`, did)),
				})
				wantValid++
			case "bad_dates":
				did := fmt.Sprintf("did:plc:baddate%d", i)
				snap.Entries = append(snap.Entries, relay.RegistryEntry{
					Labeler: relay.Labeler{
						DID: did, Enabled: true, CreatedAt: "garbage", UpdatedAt: "also-garbage",
					},
					Raw: []byte(fmt.Sprintf(`{"did":%q,"createdAt":"garbage"}`, did)),
				})
				wantValid++
			case "bad_did":
				raw := []byte(fmt.Sprintf(`{"did":"not a did %d"}`, i))
				snap.Entries = append(snap.Entries, relay.RegistryEntry{
					Labeler: relay.Labeler{DID: fmt.Sprintf("not a did %d", i)},
					Raw:     raw,
				})
				wantInvalid++
			case "pre_invalid":
				raw := []byte(fmt.Sprintf(`{"did":"did:plc:broken%d","enabled":"yes"}`, i))
				snap.Invalid = append(snap.Invalid, relay.InvalidRegistryEntry{
					DID: fmt.Sprintf("did:plc:broken%d", i), Reason: "malformed JSON", Raw: raw,
				})
				wantInvalid++
			}
		}

		if err := ingest.ReplaceRegistry(ctx, snap); err != nil {
			rt.Fatalf("ReplaceRegistry: %v", err)
		}
		lbls, err := db.ListLabelers(ctx, store.LabelerQuery{Limit: 200})
		if err != nil {
			rt.Fatal(err)
		}
		if len(lbls.Labelers) != wantValid {
			rt.Fatalf("valid labelers = %d, want %d", len(lbls.Labelers), wantValid)
		}
		origs, err := db.ListAllOrigins(ctx)
		if err != nil {
			rt.Fatal(err)
		}
		if len(origs) != wantValid {
			rt.Fatalf("origins = %d, want %d", len(origs), wantValid)
		}
		rejected, err := db.ListRejectedRegistryEntries(ctx)
		if err != nil {
			rt.Fatal(err)
		}
		if len(rejected) != wantInvalid {
			rt.Fatalf("rejected = %d, want %d", len(rejected), wantInvalid)
		}
		for _, r := range rejected {
			if len(bytes.TrimSpace(r.Raw)) == 0 || r.Reason == "" {
				rt.Fatalf("rejected entry missing raw/reason: %+v", r)
			}
		}
	})
}
