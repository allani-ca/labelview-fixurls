package httpapi_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"labelview/internal/httpapi"
	"labelview/internal/store"
)

const (
	labelerDID = "did:plc:labeler"
	otherDID   = "did:web:example.com:labeler"

	getLabelerPath        = "/xrpc/town.aly.labelview.getLabeler"
	getLabelersPath       = "/xrpc/town.aly.labelview.getLabelers"
	getLabelerEventsPath  = "/xrpc/town.aly.labelview.getLabelerEvents"
	getOriginBackfillPath = "/xrpc/town.aly.labelview.getOriginBackfill"
)

func TestGetLabelerEventsCursorPreservesOrderingAcrossNewEvents(t *testing.T) {
	db, err := store.Open(t.Context(), ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	// A maximum-length identifier and its issued cursor must fit in one query.
	labelerDID := "did:web:" + strings.Repeat("a", 2040)
	older := time.Date(2025, time.October, 27, 8, 30, 0, 0, time.UTC)
	newer := older.Add(time.Minute)
	appendEvents := func(sequence int64, events ...store.Event) {
		t.Helper()
		for position := range events {
			events[position].UpstreamSequence = sequence
			events[position].BatchPosition = position
			events[position].SubjectURI = "at://did:plc:author/app.bsky.feed.post/example"
		}
		if err := db.ApplyFrame(t.Context(), store.Frame{
			Sequence: sequence, ReceivedAt: newer.Add(time.Duration(sequence) * time.Minute),
			Labelers: []store.Labeler{
				{DID: labelerDID, Source: "relay", Enabled: true},
				{DID: otherDID, Source: "relay", Enabled: true},
			},
			Events: events,
		}); err != nil {
			t.Fatal(err)
		}
	}
	appendEvents(1,
		store.Event{LabelerDID: labelerDID, CreatedAt: newer, Value: "same-time-earlier"},
		store.Event{LabelerDID: labelerDID, CreatedAt: older, Value: "oldest"},
		store.Event{LabelerDID: otherDID, CreatedAt: newer, Value: "other-labeler"},
	)
	appendEvents(2,
		store.Event{LabelerDID: labelerDID, CreatedAt: newer, Value: "same-time-later"},
	)

	handler := httpapi.New(db)
	path := getLabelerEventsPath + "?labeler=" + url.QueryEscape(labelerDID)
	first := readEventsPage(t, handler, path+"&limit=1", "same-time-later")
	if first == "" {
		t.Fatal("expected cursor for more events")
	}

	appendEvents(3, store.Event{LabelerDID: labelerDID, CreatedAt: newer.Add(time.Minute), Value: "new-arrival"})
	if err := db.ReplaceRegistry(t.Context(), nil, nil); err != nil {
		t.Fatal(err)
	}
	last := readEventsPage(t, handler, path+"&limit=2&cursor="+url.QueryEscape(first), "same-time-earlier", "oldest")
	if last != "" {
		t.Fatalf("cursor on final page = %q", last)
	}

	expectXRPCError(t, handler, http.MethodGet, getLabelerEventsPath+"?labeler="+url.QueryEscape(otherDID)+
		"&cursor="+url.QueryEscape(first), http.StatusBadRequest, "InvalidCursor")
}

func TestGetLabelerEventsValidation(t *testing.T) {
	handler := httpapi.New(failingReader{err: errors.New("private database error")})
	for _, query := range []struct {
		raw  string
		code string
	}{
		{"", "InvalidRequest"},
		{"labeler=did:m123:val", "InvalidRequest"},
		{"labeler=bad-did", "InvalidRequest"},
		{"labeler=" + url.QueryEscape(labelerDID) + "&limit=0", "InvalidRequest"},
		{"labeler=" + url.QueryEscape(labelerDID) + "&limit=201", "InvalidRequest"},
		{"labeler=" + url.QueryEscape(labelerDID) + "&limit=1&limit=2", "InvalidRequest"},
		{"labeler=" + url.QueryEscape(labelerDID) + "&limit=abc", "InvalidRequest"},
		{"labeler=" + url.QueryEscape(labelerDID) + "&unknown=1", "InvalidRequest"},
		{"labeler=" + url.QueryEscape(labelerDID) + "&limit=%zz", "InvalidRequest"},
		{"labeler=" + url.QueryEscape(labelerDID) + "&limit=" + strings.Repeat("0", 5000), "InvalidRequest"},
		{"labeler=" + url.QueryEscape(labelerDID) + "&cursor=", "InvalidCursor"},
		{"labeler=" + url.QueryEscape(labelerDID) + "&cursor=bad!", "InvalidCursor"},
	} {
		t.Run(query.raw[:min(len(query.raw), 60)], func(t *testing.T) {
			expectXRPCError(t, handler, http.MethodGet, getLabelerEventsPath+"?"+query.raw, http.StatusBadRequest, query.code)
		})
	}
}

func TestGetLabelerAndErrors(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	createdAt := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	upstreamSeq := int64(21)
	if err := db.UpsertLabelers(ctx, []store.Labeler{{
		DID: labelerDID, Endpoint: "https://labeler.example", Source: "directory", Enabled: true,
		CreatedAt: createdAt, UpdatedAt: createdAt.Add(time.Hour), LastUpstreamSeq: &upstreamSeq,
		Declarations: []string{"app.bsky.labeler.service"},
	}}); err != nil {
		t.Fatal(err)
	}
	handler := httpapi.New(db)

	response := request(handler, http.MethodGet, getLabelerPath+"?labeler="+url.QueryEscape(labelerDID))
	var body struct {
		Labeler struct {
			DID          string    `json:"did"`
			Endpoint     string    `json:"endpoint"`
			Enabled      bool      `json:"enabled"`
			CreatedAt    time.Time `json:"createdAt"`
			UpdatedAt    time.Time `json:"updatedAt"`
			Declarations []string  `json:"declarations"`
		} `json:"labeler"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || body.Labeler.DID != labelerDID ||
		body.Labeler.Endpoint != "https://labeler.example" || !body.Labeler.Enabled ||
		!body.Labeler.CreatedAt.Equal(createdAt) ||
		len(body.Labeler.Declarations) != 1 || body.Labeler.Declarations[0] != "app.bsky.labeler.service" {
		t.Fatalf("labeler response = %d %s", response.Code, response.Body)
	}

	expectXRPCError(t, handler, http.MethodGet, getLabelerPath+"?labeler="+url.QueryEscape(otherDID),
		http.StatusNotFound, "LabelerNotFound")
	expectXRPCError(t, handler, http.MethodGet, getLabelerPath, http.StatusBadRequest, "InvalidRequest")
	expectXRPCError(t, handler, http.MethodGet, getLabelerPath+"?labeler=bad-did",
		http.StatusBadRequest, "InvalidRequest")
	expectXRPCError(t, handler, http.MethodGet, getLabelerPath+"?labeler="+url.QueryEscape(labelerDID)+"&extra=1",
		http.StatusBadRequest, "InvalidRequest")

	failing := httpapi.New(failingReader{err: errors.New("private database error")})
	expectXRPCError(t, failing, http.MethodGet, getLabelerPath+"?labeler="+url.QueryEscape(labelerDID),
		http.StatusInternalServerError, "InternalServerError")
}

func TestGetLabelersPagination(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	entries := []store.Labeler{
		{DID: labelerDID, Enabled: true, Declarations: []string{"app.bsky.labeler.service"}},
		{DID: "did:plc:middle", Enabled: true},
		{DID: otherDID, Enabled: false},
	}
	if err := db.UpsertLabelers(ctx, entries); err != nil {
		t.Fatal(err)
	}
	handler := httpapi.New(db)

	first := readLabelersPage(t, handler, getLabelersPath+"?limit=2", labelerDID, "did:plc:middle")
	if first == "" {
		t.Fatal("expected continuation cursor")
	}
	second := readLabelersPage(t, handler, getLabelersPath+"?limit=2&cursor="+url.QueryEscape(first), otherDID)
	if second != "" {
		t.Fatalf("unexpected continuation cursor %q", second)
	}
	// Events cursors are bound to their method and their labeler.
	expectXRPCError(t, handler, http.MethodGet, getLabelerEventsPath+"?labeler="+url.QueryEscape(labelerDID)+
		"&cursor="+url.QueryEscape(first), http.StatusBadRequest, "InvalidCursor")

	for _, query := range []struct {
		raw  string
		name string
	}{
		{"limit=0", "InvalidRequest"},
		{"limit=201", "InvalidRequest"},
		{"limit=x", "InvalidRequest"},
		{"cursor=bad!", "InvalidCursor"},
	} {
		expectXRPCError(t, handler, http.MethodGet, getLabelersPath+"?"+query.raw, http.StatusBadRequest, query.name)
	}
}

func TestXRPCUnknownMethodsAndTransports(t *testing.T) {
	db, err := store.Open(t.Context(), ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	handler := httpapi.New(db)

	expectXRPCError(t, handler, http.MethodGet, "/xrpc/com.atproto.sync.getBlob",
		http.StatusNotFound, "MethodNotFound")
	expectXRPCError(t, handler, http.MethodGet, "/xrpc/town.aly.labelview.getSomething",
		http.StatusNotFound, "MethodNotFound")

	// CORS and method handling on an XRPC path.
	req := httptest.NewRequest(http.MethodGet, getLabelersPath, nil)
	req.Header.Set("Origin", "https://client.example")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)
	if origin := recorder.Header().Get("Access-Control-Allow-Origin"); origin != "*" ||
		recorder.Code != http.StatusOK || recorder.Body.String() != "{\"labelers\":[]}\n" {
		t.Fatalf("empty registry response = %d %s, origin %q", recorder.Code, recorder.Body, origin)
	}
	req = httptest.NewRequest(http.MethodOptions, getLabelersPath, nil)
	req.Header.Set("Origin", "https://client.example")
	req.Header.Set("Access-Control-Request-Method", http.MethodGet)
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)
	if recorder.Code != http.StatusNoContent ||
		!strings.Contains(recorder.Header().Get("Access-Control-Allow-Methods"), http.MethodGet) {
		t.Fatalf("preflight = %d %v", recorder.Code, recorder.Header())
	}
	expectXRPCError(t, handler, http.MethodPost, getLabelersPath, http.StatusMethodNotAllowed, "InvalidRequest")

	// The operational health endpoint keeps its private JSON error shape.
	expectError(t, handler, http.MethodPost, "/healthz", http.StatusMethodNotAllowed, "method_not_allowed")
	expectError(t, handler, http.MethodGet, "/nowhere", http.StatusNotFound, "not_found")
}

func TestHealthReads(t *testing.T) {
	state := store.State{
		Cursor:   42,
		GapCount: 1,
		LastGap:  &store.Gap{FromSequence: 33, ToSequence: 38, Reason: "outdated_cursor"},
	}
	handler := httpapi.New(failingReader{state: state})
	response := request(handler, http.MethodGet, "/healthz")
	var health struct {
		Status   string `json:"status"`
		Cursor   int64  `json:"cursor"`
		GapCount int64  `json:"gapCount"`
		LastGap  struct {
			Reason string `json:"reason"`
		} `json:"lastGap"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &health); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || health.Status != "ok" || health.Cursor != 42 ||
		health.GapCount != 1 || health.LastGap.Reason != "outdated_cursor" {
		t.Fatalf("health response = %d %s", response.Code, response.Body)
	}

	handler = httpapi.New(failingReader{err: errors.New("private database error")})
	expectError(t, handler, http.MethodGet, "/healthz", http.StatusServiceUnavailable, "storage_unavailable")
	expectXRPCError(t, handler, http.MethodGet, getLabelersPath, http.StatusInternalServerError, "InternalServerError")
}

type failingReader struct {
	state  store.State
	origin store.Origin
	err    error
}

func (reader failingReader) GetLabeler(context.Context, string) (store.Labeler, bool, error) {
	return store.Labeler{}, false, reader.err
}

func (reader failingReader) ListLabelers(context.Context, store.LabelerQuery) (store.LabelerPage, error) {
	return store.LabelerPage{}, reader.err
}

func (reader failingReader) ListLabeledPosts(context.Context, string, store.PostPosition, int) ([]store.IndexedPost, *store.PostPosition, error) {
	return nil, nil, reader.err
}

func (reader failingReader) ListEvents(context.Context, store.EventQuery) (store.EventPage, error) {
	return store.EventPage{}, reader.err
}

func (reader failingReader) GetOrigin(_ context.Context, did string) (store.Origin, bool, error) {
	if reader.origin.DID != "" && reader.origin.DID == did {
		return reader.origin, true, nil
	}
	return store.Origin{}, false, reader.err
}

func (reader failingReader) ListOrigins(context.Context, store.OriginQuery) (store.OriginPage, error) {
	return store.OriginPage{}, reader.err
}

func (reader failingReader) State(context.Context) (store.State, error) {
	return reader.state, reader.err
}

// TestGetOriginBackfillServesCoverage checks the per-origin coverage method:
// one origin by DID, paginated listing with method-bound cursors, honest
// history basis reporting, and typed errors.
func TestGetOriginBackfillServesCoverage(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	discoveredAt := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	if err := db.UpsertOrigins(ctx, []store.Origin{
		{DID: "did:plc:alpha", Endpoint: "https://alpha.example"},
		{DID: "did:plc:beta"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.UpsertDeclaredOrigins(ctx, []string{"did:plc:gamma"}); err != nil {
		t.Fatal(err)
	}
	if err := db.MarkOriginResult(ctx, "did:plc:alpha", store.OriginOutcome{
		Status: store.OriginQuiet, Attempts: 0,
		ResolvedEndpoint: "https://verified.example", ResolvedSource: "didDocument",
	}); err != nil {
		t.Fatal(err)
	}
	// Replay from the origin's beginning: the first observed sequence is 1,
	// so the history basis is honestly reported as "start".
	if _, _, err := db.ApplyOriginFrame(ctx, store.OriginFrame{
		DID: "did:plc:alpha", Seq: 1, ReceivedAt: discoveredAt, Events: []store.Event{{
			UpstreamSequence: 1, BatchPosition: 0, LabelerDID: "did:plc:alpha",
			SubjectURI: "did:plc:first", Value: "first",
			CreatedAt: discoveredAt, CreatedKey: "2026-11-01T00:00:00.000000000000000000000000000000",
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.ApplyOriginFrame(ctx, store.OriginFrame{
		DID: "did:plc:alpha", Seq: 900, ReceivedAt: discoveredAt.Add(time.Minute), Events: []store.Event{{
			UpstreamSequence: 900, BatchPosition: 0, LabelerDID: "did:plc:alpha",
			SubjectURI: "did:plc:subject", Value: "spam",
			CreatedAt: discoveredAt.Add(time.Minute), CreatedKey: "2026-11-01T00:01:00.000000000000000000000000000000",
		}},
	}); err != nil {
		t.Fatal(err)
	}
	handler := httpapi.New(db)

	// One origin by DID, including the honest "start" basis and coverage.
	response := request(handler, http.MethodGet, getOriginBackfillPath+"?origin="+url.QueryEscape("did:plc:alpha"))
	var page struct {
		Origins []struct {
			DID              string     `json:"did"`
			Status           string     `json:"status"`
			Endpoint         string     `json:"endpoint"`
			EndpointSource   string     `json:"endpointSource"`
			DiscoverySource  string     `json:"discoverySource"`
			DiscoveredAt     *time.Time `json:"discoveredAt"`
			Cursor           int64      `json:"cursor"`
			LatestSeq        *int64     `json:"latestSeq"`
			EarliestSeq      *int64     `json:"earliestSeq"`
			HistoryBasis     string     `json:"historyBasis"`
			LabelsApplied    int64      `json:"labelsApplied"`
			LabelsDuplicated int64      `json:"labelsDuplicated"`
			RejectedMessages int64      `json:"rejectedMessages"`
			LastAttemptAt    *time.Time `json:"lastAttemptAt"`
			Attempts         int64      `json:"attempts"`
		} `json:"origins"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || len(page.Origins) != 1 {
		t.Fatalf("origin lookup = %d %s", response.Code, response.Body)
	}
	origin := page.Origins[0]
	if origin.DID != "did:plc:alpha" || origin.Status != "quiet" ||
		origin.Endpoint != "https://verified.example" || origin.EndpointSource != "didDocument" ||
		origin.DiscoverySource != "registry" || origin.Cursor != 900 ||
		origin.LatestSeq == nil || *origin.LatestSeq != 900 ||
		origin.EarliestSeq == nil || *origin.EarliestSeq != 1 ||
		origin.HistoryBasis != "start" || origin.LabelsApplied != 2 ||
		origin.LabelsDuplicated != 0 || origin.RejectedMessages != 0 ||
		origin.Attempts != 0 || origin.DiscoveredAt == nil {
		t.Fatalf("origin coverage = %+v", origin)
	}

	// Paginated listing in DID order with method-bound cursors.
	first := readOriginsPage(t, handler, getOriginBackfillPath+"?limit=2", "did:plc:alpha", "did:plc:beta")
	if first == "" {
		t.Fatal("expected continuation cursor")
	}
	second := readOriginsPage(t, handler, getOriginBackfillPath+"?limit=2&cursor="+url.QueryEscape(first), "did:plc:gamma")
	if second != "" {
		t.Fatalf("unexpected continuation cursor %q", second)
	}
	// A never-visited origin reports its history honestly as unknown.
	response = request(handler, http.MethodGet, getOriginBackfillPath+"?origin="+url.QueryEscape("did:plc:gamma"))
	page.Origins = nil
	if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Origins) != 1 || page.Origins[0].HistoryBasis != "unknown" ||
		page.Origins[0].DiscoverySource != "declaration" || page.Origins[0].LatestSeq != nil {
		t.Fatalf("gamma = %+v", page.Origins)
	}

	expectXRPCError(t, handler, http.MethodGet, getOriginBackfillPath+"?origin=bad-did",
		http.StatusBadRequest, "InvalidRequest")
	expectXRPCError(t, handler, http.MethodGet, getOriginBackfillPath+"?cursor=bad!",
		http.StatusBadRequest, "InvalidCursor")
	expectXRPCError(t, handler, http.MethodGet, getOriginBackfillPath+"?origin="+url.QueryEscape("did:plc:missing"),
		http.StatusNotFound, "OriginNotFound")
	expectXRPCError(t, handler, http.MethodGet, getOriginBackfillPath+"?unknown=1",
		http.StatusBadRequest, "InvalidRequest")
	expectXRPCError(t, handler, http.MethodGet, getOriginBackfillPath+"?origin="+url.QueryEscape("did:plc:alpha")+"&limit=1",
		http.StatusBadRequest, "InvalidRequest")
	expectXRPCError(t, handler, http.MethodGet, getOriginBackfillPath+"?origin="+url.QueryEscape("did:plc:alpha")+"&cursor=bad!",
		http.StatusBadRequest, "InvalidRequest")
	// Events cursors do not work on this method.
	expectXRPCError(t, handler, http.MethodGet, getOriginBackfillPath+"?cursor="+url.QueryEscape("1"),
		http.StatusBadRequest, "InvalidCursor")
	expectXRPCError(t, handler, http.MethodPost, getOriginBackfillPath, http.StatusMethodNotAllowed, "InvalidRequest")

	failing := httpapi.New(failingReader{err: errors.New("private database error")})
	expectXRPCError(t, failing, http.MethodGet, getOriginBackfillPath+"?origin="+url.QueryEscape(labelerDID),
		http.StatusInternalServerError, "InternalServerError")
	expectXRPCError(t, failing, http.MethodGet, getOriginBackfillPath,
		http.StatusInternalServerError, "InternalServerError")
}

func readOriginsPage(t *testing.T, handler http.Handler, path string, expectedDIDs ...string) string {
	t.Helper()
	response := request(handler, http.MethodGet, path)
	if response.Code != http.StatusOK {
		t.Fatalf("GET %s = %d %s", path, response.Code, response.Body)
	}
	var page struct {
		Origins []struct {
			DID string `json:"did"`
		} `json:"origins"`
		Cursor string `json:"cursor"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	dids := make([]string, 0, len(page.Origins))
	for _, origin := range page.Origins {
		dids = append(dids, origin.DID)
	}
	if !reflect.DeepEqual(dids, expectedDIDs) {
		t.Fatalf("origins = %v, want %v", dids, expectedDIDs)
	}
	return page.Cursor
}

func readEventsPage(t *testing.T, handler http.Handler, path string, expectedValues ...string) string {
	t.Helper()
	response := request(handler, http.MethodGet, path)
	if response.Code != http.StatusOK {
		t.Fatalf("GET %s = %d %s", path, response.Code, response.Body)
	}
	var page struct {
		Events []struct {
			Value string `json:"value"`
		} `json:"events"`
		Cursor string `json:"cursor"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	values := make([]string, 0, len(page.Events))
	for _, event := range page.Events {
		values = append(values, event.Value)
	}
	if !reflect.DeepEqual(values, expectedValues) {
		t.Fatalf("events = %v, want %v", values, expectedValues)
	}
	return page.Cursor
}

func readLabelersPage(t *testing.T, handler http.Handler, path string, expectedDIDs ...string) string {
	t.Helper()
	response := request(handler, http.MethodGet, path)
	if response.Code != http.StatusOK {
		t.Fatalf("GET %s = %d %s", path, response.Code, response.Body)
	}
	var page struct {
		Labelers []struct {
			DID string `json:"did"`
		} `json:"labelers"`
		Cursor string `json:"cursor"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	dids := make([]string, 0, len(page.Labelers))
	for _, labeler := range page.Labelers {
		dids = append(dids, labeler.DID)
	}
	if !reflect.DeepEqual(dids, expectedDIDs) {
		t.Fatalf("labelers = %v, want %v", dids, expectedDIDs)
	}
	return page.Cursor
}

func request(handler http.Handler, method, path string) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(method, path, nil))
	return recorder
}

func expectXRPCError(t *testing.T, handler http.Handler, method, path string, status int, name string) {
	t.Helper()
	response := request(handler, method, path)
	var body struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("%s %s = %d %s, JSON error = %v", method, path, response.Code, response.Body, err)
	}
	if response.Code != status || body.Error != name {
		t.Fatalf("%s %s = %d %s, want %d %s", method, path, response.Code, response.Body, status, name)
	}
	if response.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("%s %s content type = %q", method, path, response.Header().Get("Content-Type"))
	}
}

func expectError(t *testing.T, handler http.Handler, method, path string, status int, code string) {
	t.Helper()
	response := request(handler, method, path)
	var body struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil || response.Code != status || body.Error != code {
		t.Fatalf("%s %s = %d %s, want %d %s, JSON error = %v", method, path, response.Code, response.Body, status, code, err)
	}
}
