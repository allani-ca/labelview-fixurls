package postindex

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"pgregory.net/rapid"

	"labelview/internal/store"
)

func TestPostIndexRunBatchedOutcomesProperty(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		ctx := context.Background()
		db, err := store.Open(ctx, ":memory:")
		if err != nil {
			rt.Fatal(err)
		}
		defer func() { _ = db.Close() }()

		const author = "did:plc:propauthor"
		const cid = "bafyreicdwixhubhirckrrt7mqcoiq4u47b7quxlm24r547qcth4bc2ubq4"
		now := time.Now().UTC()

		nPosts := rapid.IntRange(1, 15).Draw(rt, "nPosts")
		type postCase struct {
			uri     string
			outcome string
			ts      string
		}
		cases := make(map[string]postCase, nPosts)
		wantResolved := make(map[string]string)
		wantTransient := make(map[string]bool)

		for i := range nPosts {
			uri := fmt.Sprintf("at://%s/app.bsky.feed.post/p%d", author, i)
			outcome := rapid.SampledFrom([]string{
				"ok",
				"record_not_found",
				"repo_not_found",
				"repo_takendown",
				"invalid_req_missing_repo",
				"invalid_req_takendown",
				"transient_503",
				"transient_429",
				"wrong_type",
			}).Draw(rt, fmt.Sprintf("p%d.outcome", i))
			ts := fmt.Sprintf("2026-01-%02dT00:00:00.250Z", i+1)
			cases[uri] = postCase{uri: uri, outcome: outcome, ts: ts}

			if err := db.ApplyFrame(ctx, store.Frame{
				Sequence: int64(i + 1), ReceivedAt: now,
				Events: []store.Event{{
					LabelerDID: "did:plc:issuer", SubjectURI: uri, Value: "spam", CreatedAt: now,
				}},
			}); err != nil {
				rt.Fatal(err)
			}

			switch outcome {
			case "ok":
				wantResolved[uri] = ts
			case "transient_503", "transient_429", "wrong_type":
				wantTransient[uri] = true
			}
		}

		var mu sync.Mutex
		seen := make(map[string]int)
		resolver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			uri := r.URL.Query().Get("at_uri")
			mu.Lock()
			seen[uri]++
			mu.Unlock()
			c, ok := cases[uri]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			switch c.outcome {
			case "ok":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"uri": uri, "cid": cid,
					"value": map[string]any{"$type": "app.bsky.feed.post", "createdAt": c.ts},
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
			case "invalid_req_takendown":
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"InvalidRequest","message":"Upstream bad request: Repo has been takendown"}`))
			case "transient_503":
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":"UpstreamError","message":"busy"}`))
			case "transient_429":
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"error":"RateLimitExceeded","message":"slow down"}`))
			case "wrong_type":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"uri": uri, "cid": cid,
					"value": map[string]any{"$type": "app.bsky.actor.profile", "createdAt": c.ts},
				})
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

		// Wait until every queued post has been processed once.
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			due, err := db.DuePosts(ctx, time.Now(), 100)
			if err == nil && len(due) == 0 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
		<-done

		// Verify resolved posts match exact expected set and descending order.
		posts, _, err := db.ListLabeledPosts(ctx, author, store.PostPosition{}, 200)
		if err != nil {
			rt.Fatal(err)
		}
		if len(posts) != len(wantResolved) {
			rt.Fatalf("resolved posts = %d, want %d", len(posts), len(wantResolved))
		}
		for _, p := range posts {
			wantTS, ok := wantResolved[p.URI]
			gotTime, gotErr := time.Parse(time.RFC3339, p.CreatedAt)
			wantTime, _ := time.Parse(time.RFC3339, wantTS)
			if !ok || gotErr != nil || !gotTime.Equal(wantTime) || p.CID != cid {
				rt.Fatalf("unexpected resolved post %+v (want ts=%q)", p, wantTS)
			}
		}

		// Verify transient failures are due in ~10m (so due at +1h), while
		// permanent misses and successes are NOT due at +1h (24h cooldown).
		dueInOneHour, err := db.DuePosts(ctx, time.Now().Add(time.Hour), 200)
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
