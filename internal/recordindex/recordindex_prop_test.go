package recordindex

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"labelview/internal/store"
)

func TestRecordIndexRunAllLexiconsProperty(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		ctx := context.Background()
		db, err := store.Open(ctx, ":memory:")
		if err != nil {
			rt.Fatal(err)
		}
		defer func() { _ = db.Close() }()

		const repo = "did:plc:proprepo"
		const cid = "bafyreicdwixhubhirckrrt7mqcoiq4u47b7quxlm24r547qcth4bc2ubq4"
		now := time.Now().UTC()

		collections := []string{
			"app.bsky.feed.post",
			"app.bsky.graph.list",
			"app.bsky.feed.generator",
			"app.bsky.actor.profile",
			"sh.tangled.repo",
		}
		nRecords := rapid.IntRange(1, 15).Draw(rt, "nRecords")
		type recCase struct {
			uri        string
			collection string
			outcome    string
			ts         string
		}
		cases := make(map[string]recCase, nRecords)
		wantLive := make(map[string]recCase)
		wantDeleted := make(map[string]bool)
		wantTransient := make(map[string]bool)

		for i := range nRecords {
			col := rapid.SampledFrom(collections).Draw(rt, fmt.Sprintf("r%d.col", i))
			rkey := fmt.Sprintf("r%d", i)
			if col == "app.bsky.actor.profile" && i == 0 {
				rkey = "self"
			}
			uri := fmt.Sprintf("at://%s/%s/%s", repo, col, rkey)
			outcome := rapid.SampledFrom([]string{
				"live_with_createdAt",
				"live_no_createdAt",
				"record_not_found",
				"repo_not_found",
				"repo_takendown",
				"invalid_req_missing_repo",
				"transient_503",
				"transient_429",
			}).Draw(rt, fmt.Sprintf("r%d.outcome", i))
			ts := fmt.Sprintf("2026-01-%02dT00:00:00.250Z", i+1)
			rc := recCase{uri: uri, collection: col, outcome: outcome, ts: ts}
			cases[uri] = rc

			if err := db.ApplyFrame(ctx, store.Frame{
				Sequence: int64(i + 1), ReceivedAt: now,
				Events: []store.Event{{
					LabelerDID: "did:plc:issuer", SubjectURI: uri, Value: "spam",
					CreatedAt: now.Add(time.Duration(i) * time.Second),
				}},
			}); err != nil {
				rt.Fatal(err)
			}

			switch outcome {
			case "live_with_createdAt", "live_no_createdAt":
				wantLive[uri] = rc
			case "record_not_found", "repo_not_found", "repo_takendown", "invalid_req_missing_repo":
				wantDeleted[uri] = true
			case "transient_503", "transient_429":
				wantTransient[uri] = true
			}
		}

		// Before the worker runs, EVERY record across every collection must
		// already be visible immediately (zero lag!).
		immediate, _, err := db.ListLabeledRecords(ctx, store.RecordQuery{DID: repo, Limit: 200})
		if err != nil || len(immediate) != nRecords {
			rt.Fatalf("zero-lag records before enrichment = %d (%v), want %d", len(immediate), err, nRecords)
		}

		resolver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			uri := r.URL.Query().Get("at_uri")
			c, ok := cases[uri]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			switch c.outcome {
			case "live_with_createdAt":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"uri": uri, "cid": cid,
					"value": map[string]any{"$type": c.collection, "createdAt": c.ts},
				})
			case "live_no_createdAt":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"uri": uri, "cid": cid,
					"value": map[string]any{"$type": c.collection, "name": "custom-lexicon"},
				})
			case "record_not_found":
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"RecordNotFound","message":"not found"}`))
			case "repo_not_found":
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"error":"RepoNotFound","message":"missing"}`))
			case "repo_takendown":
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"RepoTakendown","message":"gone"}`))
			case "invalid_req_missing_repo":
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"InvalidRequest","message":"Upstream bad request: Could not find repo: did:plc:x"}`))
			case "transient_503":
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":"UpstreamError","message":"busy"}`))
			case "transient_429":
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"error":"RateLimitExceeded","message":"slow down"}`))
			}
		}))
		defer resolver.Close()

		workers := rapid.IntRange(1, 6).Draw(rt, "workers")
		idx, err := NewWithWorkers(resolver.URL, workers, db, slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err != nil {
			rt.Fatal(err)
		}
		idx.errorDelay = 5 * time.Millisecond

		runCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			idx.Run(runCtx)
		}()

		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			due, err := db.DueRecords(ctx, time.Now(), 100)
			if err == nil && len(due) == 0 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
		<-done

		// Default listing (includeDeleted=false) must contain live + transient
		// (unresolved) records, and exclude confirmed-deleted records.
		visible, _, err := db.ListLabeledRecords(ctx, store.RecordQuery{DID: repo, Limit: 200})
		if err != nil {
			rt.Fatal(err)
		}
		if len(visible) != len(wantLive)+len(wantTransient) {
			rt.Fatalf("visible records = %d, want %d (live=%d transient=%d)",
				len(visible), len(wantLive)+len(wantTransient), len(wantLive), len(wantTransient))
		}
		for _, rec := range visible {
			if wantDeleted[rec.URI] {
				rt.Fatalf("confirmed-deleted record %s appeared in default listing", rec.URI)
			}
			if rc, ok := wantLive[rec.URI]; ok {
				if rec.CID != cid || rec.Collection != rc.collection || rec.Deleted {
					rt.Fatalf("live record mismatch: %+v", rec)
				}
				if rc.outcome == "live_with_createdAt" {
					gotT, gerr := time.Parse(time.RFC3339, rec.CreatedAt)
					wantT, _ := time.Parse(time.RFC3339, rc.ts)
					if gerr != nil || !gotT.Equal(wantT) {
						rt.Fatalf("live createdAt = %q (%v), want %q", rec.CreatedAt, gerr, rc.ts)
					}
				} else if rec.CreatedAt != "" {
					rt.Fatalf("record without createdAt fabricated %q", rec.CreatedAt)
				}
			}
		}

		// includeDeleted=true must return every record, marking confirmed misses deleted=true.
		all, _, err := db.ListLabeledRecords(ctx, store.RecordQuery{DID: repo, IncludeDeleted: true, Limit: 200})
		if err != nil || len(all) != nRecords {
			rt.Fatalf("all records = %d (%v), want %d", len(all), err, nRecords)
		}
		for _, rec := range all {
			if rec.Deleted != wantDeleted[rec.URI] {
				rt.Fatalf("record %s deleted=%v, want %v", rec.URI, rec.Deleted, wantDeleted[rec.URI])
			}
		}

		// Transient failures must be due in 10m (so due at +1h), while live and
		// confirmed-deleted records wait 24h.
		dueInOneHour, err := db.DueRecords(ctx, time.Now().Add(time.Hour), 200)
		if err != nil {
			rt.Fatal(err)
		}
		var wantDue []string
		for uri := range wantTransient {
			wantDue = append(wantDue, uri)
		}
		slices.Sort(dueInOneHour)
		slices.Sort(wantDue)
		if !slices.Equal(dueInOneHour, wantDue) {
			rt.Fatalf("due in 1h = %v, want transient set %v", dueInOneHour, wantDue)
		}
	})
}

func TestRequeueAndRestartPersistence(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "labels.db")
	db, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}

	const repo = "did:plc:subject"
	const uri = "at://" + repo + "/app.bsky.graph.list/3k2yihcrp6f2c"
	const cid = "bafyreicdwixhubhirckrrt7mqcoiq4u47b7quxlm24r547qcth4bc2ubq4"
	now := time.Now().UTC()

	if err := db.ApplyFrame(ctx, store.Frame{
		Sequence: 1, ReceivedAt: now,
		Events: []store.Event{{LabelerDID: "did:plc:issuer", SubjectURI: uri, Value: "spam", CreatedAt: now}},
	}); err != nil {
		t.Fatal(err)
	}

	resolver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"uri": uri, "cid": cid,
			"value": map[string]any{"$type": "app.bsky.graph.list", "name": "test list"},
		})
	}))
	defer resolver.Close()

	idx, err := New(resolver.URL, db, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	res, err := idx.lookup(ctx, uri)
	if err != nil || res.Status != store.RecordLookupLive || res.CID != cid || res.SortKey == "" {
		t.Fatalf("lookup = %+v, %v (expected TID-derived SortKey)", res, err)
	}
	res.URI = uri
	res.Next = time.Now().Add(24 * time.Hour)
	if err := db.SaveRecordLookups(ctx, []store.RecordLookupResult{res}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	if due, err := db.DueRecords(ctx, time.Now(), 10); err != nil || len(due) != 0 {
		t.Fatalf("unexpected due records after restart: %v %v", due, err)
	}
	if count, err := db.RequeueRecords(ctx, "did:plc:other"); err != nil || count != 0 {
		t.Fatalf("unrelated repo queued %d: %v", count, err)
	}
	if count, err := db.RequeueRecords(ctx, repo); err != nil || count != 1 {
		t.Fatalf("requeue repo = %d, %v", count, err)
	}
	if due, err := db.DueRecords(ctx, time.Now(), 10); err != nil || len(due) != 1 || due[0] != uri {
		t.Fatalf("due after requeue = %v, %v", due, err)
	}
}
