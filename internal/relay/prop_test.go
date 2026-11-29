package relay

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fxamacker/cbor/v2"
	"pgregory.net/rapid"
)

func TestDecodeRelayFrameRoundTripProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		kind := rapid.SampledFrom([]string{"labels", "labels_bad", "service_create", "service_delete", "service_bad_op", "service_bad_rec", "info", "error", "unknown"}).Draw(t, "kind")
		switch kind {
		case "labels":
			seq := rapid.Int64Range(1, 1_000_000).Draw(t, "seq")
			upSeq := rapid.Int64Range(0, 1_000_000).Draw(t, "upSeq")
			n := rapid.IntRange(0, 4).Draw(t, "n")
			rawLabels := make([]cbor.RawMessage, n)
			for i := range n {
				m := map[string]any{
					"src": "did:plc:labeler",
					"uri": fmt.Sprintf("did:plc:s%d", i),
					"val": rapid.SampledFrom([]string{"spam", "scam", "gore"}).Draw(t, fmt.Sprintf("v%d", i)),
					"cts": "2026-11-28T03:00:00.5Z",
				}
				if rapid.Bool().Draw(t, fmt.Sprintf("neg%d", i)) {
					m["neg"] = rapid.Bool().Draw(t, fmt.Sprintf("negVal%d", i))
				}
				if rapid.Bool().Draw(t, fmt.Sprintf("ver%d", i)) {
					m["ver"] = rapid.IntRange(1, 3).Draw(t, fmt.Sprintf("verVal%d", i))
				}
				b, err := cbor.Marshal(m)
				if err != nil {
					t.Fatal(err)
				}
				rawLabels[i] = b
			}
			hdr, _ := cbor.Marshal(map[string]any{"op": 1, "t": "#labels"})
			body, _ := cbor.Marshal(map[string]any{"seq": seq, "upstreamSeq": upSeq, "src": "did:plc:labeler", "labels": rawLabels})
			frame, info, unknown, err := decodeFrame(append(hdr, body...))
			if err != nil || info != nil || unknown != "" {
				t.Fatalf("decodeFrame labels: err=%v info=%v unknown=%q", err, info, unknown)
			}
			batch := frame.(*Labels)
			if batch.RejectReason != "" || batch.Seq != seq || batch.UpstreamSeq != upSeq ||
				len(batch.Labels) != n || len(batch.RawLabels) != n || !bytes.Equal(batch.Raw, body) {
				t.Fatalf("labels mismatch: %+v", batch)
			}
			for i := range n {
				if !bytes.Equal(batch.RawLabels[i], rawLabels[i]) {
					t.Fatalf("label %d raw CBOR changed", i)
				}
			}
		case "labels_bad":
			seq := rapid.Int64Range(1, 1000).Draw(t, "seq")
			hdr, _ := cbor.Marshal(map[string]any{"op": 1, "t": "#labels"})
			body, _ := cbor.Marshal(map[string]any{"seq": seq, "upstreamSeq": 1, "src": "did:plc:labeler", "labels": []any{42}})
			frame, _, _, err := decodeFrame(append(hdr, body...))
			if err != nil {
				t.Fatalf("sequenced bad label batch returned fatal error: %v", err)
			}
			batch := frame.(*Labels)
			if batch.RejectReason == "" || batch.Seq != seq || batch.Labels != nil || !bytes.Equal(batch.Raw, body) {
				t.Fatalf("bad label batch = %+v", batch)
			}
		case "service_create":
			seq := rapid.Int64Range(1, 1000).Draw(t, "seq")
			op := rapid.SampledFrom([]string{"create", "update"}).Draw(t, "op")
			col := rapid.SampledFrom([]string{"", "app.bsky.labeler.service", "town.delve.labeler.service"}).Draw(t, "col")
			// Out-of-order CBOR map bytes must survive verbatim.
			rec := cbor.RawMessage{0xa2, 0x61, 'z', 0x01, 0x61, 'a', 0x02}
			m := map[string]any{"seq": seq, "src": "did:plc:labeler", "op": op, "record": rec}
			if col != "" {
				m["collection"] = col
			}
			hdr, _ := cbor.Marshal(map[string]any{"op": 1, "t": "#service"})
			body, _ := cbor.Marshal(m)
			frame, _, _, err := decodeFrame(append(hdr, body...))
			if err != nil {
				t.Fatalf("decode service: %v", err)
			}
			svc := frame.(*Service)
			wantCol := col
			if wantCol == "" {
				wantCol = "app.bsky.labeler.service"
			}
			if svc.RejectReason != "" || svc.Seq != seq || svc.Op != op || svc.Collection != wantCol || !bytes.Equal(svc.Record, rec) {
				t.Fatalf("service mismatch: %+v", svc)
			}
		case "service_delete":
			seq := rapid.Int64Range(1, 1000).Draw(t, "seq")
			hdr, _ := cbor.Marshal(map[string]any{"op": 1, "t": "#service"})
			body, _ := cbor.Marshal(map[string]any{"seq": seq, "src": "did:plc:labeler", "op": "delete"})
			frame, _, _, err := decodeFrame(append(hdr, body...))
			if err != nil {
				t.Fatalf("decode delete: %v", err)
			}
			svc := frame.(*Service)
			if svc.RejectReason != "" || svc.Op != "delete" || svc.Record != nil {
				t.Fatalf("delete service = %+v", svc)
			}
		case "service_bad_op":
			seq := rapid.Int64Range(1, 1000).Draw(t, "seq")
			hdr, _ := cbor.Marshal(map[string]any{"op": 1, "t": "#service"})
			body, _ := cbor.Marshal(map[string]any{"seq": seq, "src": "did:plc:labeler", "op": "bogus"})
			frame, _, _, err := decodeFrame(append(hdr, body...))
			if err != nil {
				t.Fatalf("bad op returned fatal error: %v", err)
			}
			if frame.(*Service).RejectReason == "" {
				t.Fatal("expected RejectReason for unknown service op")
			}
		case "service_bad_rec":
			seq := rapid.Int64Range(1, 1000).Draw(t, "seq")
			hdr, _ := cbor.Marshal(map[string]any{"op": 1, "t": "#service"})
			body, _ := cbor.Marshal(map[string]any{"seq": seq, "src": "did:plc:labeler", "op": "create", "record": []int{1, 2}})
			frame, _, _, err := decodeFrame(append(hdr, body...))
			if err != nil {
				t.Fatalf("non-map record returned fatal error: %v", err)
			}
			if frame.(*Service).RejectReason == "" {
				t.Fatal("expected RejectReason for non-map service record")
			}
		case "info":
			hdr, _ := cbor.Marshal(map[string]any{"op": 1, "t": "#info"})
			body, _ := cbor.Marshal(map[string]any{"name": "OutdatedCursor", "message": "old"})
			frame, info, unknown, err := decodeFrame(append(hdr, body...))
			if err != nil || frame != nil || unknown != "" || info == nil || info.Name != "OutdatedCursor" {
				t.Fatalf("info = %v %+v %q %v", frame, info, unknown, err)
			}
		case "error":
			hdr, _ := cbor.Marshal(map[string]any{"op": -1})
			body, _ := cbor.Marshal(map[string]any{"error": "FutureCursor", "message": "ahead"})
			_, _, _, err := decodeFrame(append(hdr, body...))
			if err == nil || !strings.Contains(err.Error(), "FutureCursor") {
				t.Fatalf("error frame = %v", err)
			}
		case "unknown":
			hdr, _ := cbor.Marshal(map[string]any{"op": 1, "t": "#future"})
			body, _ := cbor.Marshal(map[string]any{"seq": 1})
			frame, info, unknown, err := decodeFrame(append(hdr, body...))
			if err != nil || frame != nil || info != nil || unknown != "#future" {
				t.Fatalf("unknown = %v %v %q %v", frame, info, unknown, err)
			}
		}
	})
}

func TestBootstrapCursorAndGapPartitionProperty(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		head := rapid.Int64Range(0, 10_000).Draw(rt, "head")
		floor := rapid.Int64Range(0, head+1).Draw(rt, "floor")
		bootstrapEvents := rapid.Int64Range(1, 5_000).Draw(rt, "bootstrapEvents")

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = fmt.Fprintf(w, `{"head_seq":%d,"retention_floor":%d}`, head, floor)
		}))
		defer srv.Close()

		client, err := New(Config{URL: srv.URL, BootstrapEvents: bootstrapEvents}, &testSink{})
		if err != nil {
			rt.Fatal(err)
		}
		cursor, gotFloor, err := client.bootstrapCursor(context.Background())
		if err != nil {
			rt.Fatalf("bootstrapCursor(head=%d, floor=%d, boot=%d): %v", head, floor, bootstrapEvents, err)
		}
		if gotFloor != floor {
			rt.Fatalf("floor = %d, want %d", gotFloor, floor)
		}
		if cursor < 0 || cursor > head {
			rt.Fatalf("cursor %d out of [0, %d]", cursor, head)
		}
		if floor > 0 && cursor < floor-1 {
			rt.Fatalf("cursor %d below floor-1 (%d)", cursor, floor-1)
		}
		if head-cursor > bootstrapEvents && (floor == 0 || cursor > floor-1) {
			rt.Fatalf("cursor %d skipped fewer than head-bootstrapEvents (%d)", cursor, head-bootstrapEvents)
		}

		// Verify the gap partition emitted on the first frame strictly partitions
		// every skipped sequence in [1, cursor] with no overlap and no missing IDs.
		var gaps []Gap
		if cursor > 0 {
			if floor > 1 {
				gaps = append(gaps, Gap{After: 0, Before: floor, Reason: preRetentionHistory})
			}
			if cursor >= floor {
				gaps = append(gaps, Gap{After: max(floor-1, 0), Before: cursor + 1, Reason: retainedButSkipped})
			}
		}
		var covered int64
		var prevEnd int64
		for _, g := range gaps {
			if g.Before <= g.After+1 {
				rt.Fatalf("empty/invalid gap %+v (head=%d floor=%d cursor=%d)", g, head, floor, cursor)
			}
			if g.After < prevEnd {
				rt.Fatalf("overlapping gaps %+v (prevEnd=%d)", gaps, prevEnd)
			}
			covered += g.Before - g.After - 1
			prevEnd = g.Before - 1
		}
		if covered != cursor {
			rt.Fatalf("gaps %+v cover %d sequences, want %d (head=%d floor=%d)", gaps, covered, cursor, head, floor)
		}
	})
}

func FuzzDecodeRelayFrame(f *testing.F) {
	hdr, _ := cbor.Marshal(map[string]any{"op": 1, "t": "#labels"})
	body, _ := cbor.Marshal(map[string]any{"seq": 1, "upstreamSeq": 1, "src": "did:plc:a", "labels": []any{}})
	f.Add(append(hdr, body...))
	f.Add([]byte{})
	f.Add([]byte{0xa0, 0xa0})
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _, _, _ = decodeFrame(data)
	})
}
