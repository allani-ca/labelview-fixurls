package postindex

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"labelview/internal/store"
)

func TestRequeueAndRestartPersistence(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "labels.db")
	db, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}

	const author = "did:plc:subject"
	const uri = "at://" + author + "/app.bsky.feed.post/p1"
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
			"value": map[string]any{"$type": "app.bsky.feed.post", "createdAt": "2026-01-01T00:00:00Z"},
		})
	}))
	defer resolver.Close()

	idx, err := New(resolver.URL, db, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.visit(ctx, uri); err != nil {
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

	if due, err := db.DuePosts(ctx, time.Now(), 10); err != nil || len(due) != 0 {
		t.Fatalf("unexpected due posts after restart: %v %v", due, err)
	}
	if count, err := db.RequeuePosts(ctx, "did:plc:other"); err != nil || count != 0 {
		t.Fatalf("unrelated author queued %d: %v", count, err)
	}
	if count, err := db.RequeuePosts(ctx, author); err != nil || count != 1 {
		t.Fatalf("requeue author = %d, %v", count, err)
	}
	if due, err := db.DuePosts(ctx, time.Now(), 10); err != nil || len(due) != 1 || due[0] != uri {
		t.Fatalf("due after requeue = %v, %v", due, err)
	}
}
