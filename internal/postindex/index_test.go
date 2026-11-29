package postindex

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"labelview/internal/httpapi"
	"labelview/internal/store"
)

func TestIndexedHistoryAndPostReplay(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "labels.db")
	db, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { db.Close() }()
	const author = "did:plc:subject"
	const labeler = "did:plc:issuer"
	const prefix = "at://" + author + "/app.bsky.feed.post/"
	const cid = "bafyreicdwixhubhirckrrt7mqcoiq4u47b7quxlm24r547qcth4bc2ubq4"
	const profile = "at://" + author + "/app.bsky.actor.profile/self"
	now := time.Now().UTC()
	for j, subject := range []string{author, profile, prefix + "new", prefix + "old", prefix + "old"} {
		if err := db.ApplyFrame(ctx, store.Frame{Sequence: int64(j + 1), ReceivedAt: now, Events: []store.Event{{LabelerDID: labeler, SubjectURI: subject, Value: "test", Negated: j == 1 || j == 4, CreatedAt: now.Add(time.Duration(j) * time.Hour)}}}); err != nil {
			t.Fatal(err)
		}
	}
	var failing atomic.Bool
	resolver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failing.Load() {
			http.Error(w, "try again", 503)
			return
		}
		uri := r.URL.Query().Get("at_uri")
		date := "2024-01-01T00:00:00Z"
		if uri == prefix+"new" {
			date = "2026-01-01T00:00:00Z"
		}
		if r.URL.Path != "/xrpc/blue.microcosm.repo.getRecordByUri" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		json.NewEncoder(w).Encode(map[string]any{"uri": uri, "cid": cid, "value": map[string]any{"$type": "app.bsky.feed.post", "createdAt": date}})
	}))
	defer resolver.Close()
	index, err := New(resolver.URL, db, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	due, err := db.DuePosts(ctx, time.Now(), 10)
	if err != nil || len(due) != 2 {
		t.Fatalf("distinct queued posts: %v %v", due, err)
	}
	for _, uri := range due {
		if err := index.visit(ctx, uri); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	due, err = db.DuePosts(ctx, time.Now(), 10)
	if err != nil || len(due) != 0 {
		t.Fatalf("unexpected work on restart: %v %v", due, err)
	}
	if count, err := db.RequeuePosts(ctx, labeler); err != nil || count != 0 {
		t.Fatalf("unrelated author queued %d: %v", count, err)
	}
	count, err := db.RequeuePosts(ctx, author)
	if err != nil || count != 2 {
		t.Fatalf("reindex: %d %v", count, err)
	}
	index.db = db
	failing.Store(true)
	if err := index.visit(ctx, prefix+"new"); err == nil {
		t.Fatal("resolver failure lost")
	}
	due, err = db.DuePosts(ctx, time.Now(), 10)
	if err != nil || len(due) != 1 || due[0] != prefix+"old" {
		t.Fatalf("requeue/retry: %v %v", due, err)
	}

	api := httpapi.New(db)
	type response struct {
		Cursor string
		Error  string
		Posts  []store.IndexedPost
		Events []struct {
			SubjectURI string
			Negated    bool
		}
	}
	query := func(method string, params url.Values, code int) response {
		t.Helper()
		w := httptest.NewRecorder()
		api.ServeHTTP(w, httptest.NewRequest("GET", "/xrpc/town.aly.labelview."+method+"?"+params.Encode(), nil))
		var body response
		if w.Code != code || json.Unmarshal(w.Body.Bytes(), &body) != nil {
			t.Fatalf("%s: %d %s", method, w.Code, w.Body)
		}
		return body
	}
	params := url.Values{"author": {author}, "limit": {"1"}}
	first := query("getLabeledPosts", params, 200)
	if len(first.Posts) != 1 || first.Posts[0].URI != prefix+"new" || first.Posts[0].CreatedAt != "2026-01-01T00:00:00Z" || first.Cursor == "" {
		t.Fatalf("first page: %+v", first)
	}
	params.Set("cursor", first.Cursor)
	last := query("getLabeledPosts", params, 200)
	if len(last.Posts) != 1 || last.Posts[0].URI != prefix+"old" || last.Posts[0].CreatedAt != "2024-01-01T00:00:00Z" || last.Cursor != "" {
		t.Fatalf("last page: %+v", last)
	}
	params.Set("author", labeler)
	if v := query("getLabeledPosts", params, 400); v.Error != "InvalidCursor" {
		t.Fatal(v)
	}
	params = url.Values{"subject": {author}, "limit": {"1"}}
	first = query("getSubjectEvents", params, 200)
	if len(first.Events) != 1 || first.Events[0].SubjectURI != profile || !first.Events[0].Negated {
		t.Fatal(first)
	}
	params.Set("cursor", first.Cursor)
	last = query("getSubjectEvents", params, 200)
	if len(last.Events) != 1 || last.Events[0].SubjectURI != author || last.Cursor != "" {
		t.Fatal(last)
	}
	params.Set("subject", prefix+"old")
	if v := query("getSubjectEvents", params, 400); v.Error != "InvalidCursor" {
		t.Fatal(v)
	}
	all := query("getSubjectEvents", url.Values{"subject": {prefix + "old"}}, 200)
	if len(all.Events) != 2 || !all.Events[0].Negated || all.Events[1].Negated {
		t.Fatal(all)
	}
	state, err := db.State(ctx)
	if err != nil || state.Cursor != 5 {
		t.Fatalf("relay cursor: %+v %v", state, err)
	}
}

func TestPermanentMissErrorsAndCleanTimestamps(t *testing.T) {
	ctx := t.Context()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	const author = "did:plc:subject"
	const missingRepo = "at://did:plc:gone/app.bsky.feed.post/abc"
	const takendownRepo = "at://did:plc:banned/app.bsky.feed.post/def"
	const validPost = "at://" + author + "/app.bsky.feed.post/ok"
	const cid = "bafyreicdwixhubhirckrrt7mqcoiq4u47b7quxlm24r547qcth4bc2ubq4"

	now := time.Now().UTC()
	for j, uri := range []string{missingRepo, takendownRepo, validPost} {
		if err := db.ApplyFrame(ctx, store.Frame{
			Sequence: int64(j + 1), ReceivedAt: now,
			Events: []store.Event{{LabelerDID: "did:plc:issuer", SubjectURI: uri, Value: "test", CreatedAt: now}},
		}); err != nil {
			t.Fatal(err)
		}
	}

	resolver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("at_uri") {
		case missingRepo:
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"InvalidRequest","message":"Upstream bad request: Could not find repo: did:plc:gone"}`))
		case takendownRepo:
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"InvalidRequest","message":"Upstream bad request: Repo has been takendown: did:plc:banned"}`))
		case validPost:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"uri": validPost, "cid": cid,
				"value": map[string]any{"$type": "app.bsky.feed.post", "createdAt": "2026-11-12T15:42:58.293Z"},
			})
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer resolver.Close()

	index, err := NewWithWorkers(resolver.URL, 4, db, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	for _, uri := range []string{missingRepo, takendownRepo, validPost} {
		if err := index.visit(ctx, uri); err != nil {
			t.Fatalf("visit(%s) returned transient error: %v", uri, err)
		}
	}
	// None of the permanent misses should be due again in 10 minutes.
	due, err := db.DuePosts(ctx, time.Now().Add(time.Hour), 10)
	if err != nil || len(due) != 0 {
		t.Fatalf("expected 24h cooldown for permanent misses, got due=%v err=%v", due, err)
	}
	posts, _, err := db.ListLabeledPosts(ctx, author, store.PostPosition{}, 10)
	if err != nil || len(posts) != 1 || posts[0].CreatedAt != "2026-11-12T15:42:58.293Z" {
		t.Fatalf("posts = %+v, err = %v", posts, err)
	}
}
