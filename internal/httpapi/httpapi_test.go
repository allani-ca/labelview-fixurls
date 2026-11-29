package httpapi_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"labelview/internal/httpapi"
	"labelview/internal/store"
)

const (
	labelerDID             = "did:plc:labeler"
	getLabelerPath         = "/xrpc/town.aly.labelview.getLabeler"
	getLabelersPath        = "/xrpc/town.aly.labelview.getLabelers"
	getLabeledRecordsPath  = "/xrpc/town.aly.labelview.getLabeledRecords"
	getRepoCollectionsPath = "/xrpc/town.aly.labelview.getRepoCollections"
	getOriginBackfillPath  = "/xrpc/town.aly.labelview.getOriginBackfill"
)

func TestXRPCTransportAndHealth(t *testing.T) {
	state := store.State{
		Cursor:   42,
		GapCount: 1,
		LastGap:  &store.Gap{FromSequence: 33, ToSequence: 38, Reason: "outdated_cursor"},
	}
	handler := httpapi.New(failingReader{state: state})

	// CORS preflight & disallowed HTTP methods.
	req := httptest.NewRequest(http.MethodOptions, getLabelersPath, nil)
	req.Header.Set("Origin", "https://client.example")
	req.Header.Set("Access-Control-Request-Method", http.MethodGet)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent ||
		rec.Header().Get("Access-Control-Allow-Origin") != "*" ||
		!strings.Contains(rec.Header().Get("Access-Control-Allow-Methods"), http.MethodGet) {
		t.Fatalf("preflight = %d %v", rec.Code, rec.Header())
	}
	expectXRPCError(t, handler, http.MethodPost, getLabelersPath, http.StatusMethodNotAllowed, "InvalidRequest")
	expectXRPCError(t, handler, http.MethodGet, "/xrpc/com.atproto.sync.getBlob", http.StatusNotFound, "MethodNotFound")
	expectError(t, handler, http.MethodPost, "/healthz", http.StatusMethodNotAllowed, "method_not_allowed")
	expectError(t, handler, http.MethodGet, "/nowhere", http.StatusNotFound, "not_found")

	// Healthy /healthz response.
	resp := request(handler, http.MethodGet, "/healthz")
	var health struct {
		Status   string `json:"status"`
		Cursor   int64  `json:"cursor"`
		GapCount int64  `json:"gapCount"`
		LastGap  struct {
			Reason string `json:"reason"`
		} `json:"lastGap"`
	}
	if err := json.Unmarshal(resp.Body.Bytes(), &health); err != nil {
		t.Fatal(err)
	}
	if resp.Code != http.StatusOK || health.Status != "ok" || health.Cursor != 42 ||
		health.GapCount != 1 || health.LastGap.Reason != "outdated_cursor" {
		t.Fatalf("health = %d %s", resp.Code, resp.Body)
	}

	// Storage failure surfaces 503 on /healthz and 500 InternalServerError on XRPC without leaking details.
	broken := httpapi.New(failingReader{err: errors.New("private sqlite error")})
	expectError(t, broken, http.MethodGet, "/healthz", http.StatusServiceUnavailable, "storage_unavailable")
	expectXRPCError(t, broken, http.MethodGet, getLabelersPath, http.StatusInternalServerError, "InternalServerError")
	expectXRPCError(t, broken, http.MethodGet, getLabelerPath+"?labeler="+url.QueryEscape(labelerDID), http.StatusInternalServerError, "InternalServerError")
	expectXRPCError(t, broken, http.MethodGet, getOriginBackfillPath, http.StatusInternalServerError, "InternalServerError")
}

func TestGetOriginBackfillHistoryBasisAndSingleLookup(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	if err := db.UpsertOrigins(ctx, []store.Origin{{DID: "did:plc:start"}, {DID: "did:plc:retained"}}); err != nil {
		t.Fatal(err)
	}
	if err := db.UpsertDeclaredOrigins(ctx, []string{"did:plc:unknown"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.ApplyOriginFrame(ctx, store.OriginFrame{
		DID: "did:plc:start", Seq: 1, ReceivedAt: base,
		Events: []store.Event{{UpstreamSequence: 1, LabelerDID: "did:plc:start", SubjectURI: "did:plc:s1", Value: "v", CreatedAt: base}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.ApplyOriginFrame(ctx, store.OriginFrame{
		DID: "did:plc:retained", Seq: 50, ReceivedAt: base,
		Events: []store.Event{{UpstreamSequence: 50, LabelerDID: "did:plc:retained", SubjectURI: "did:plc:s2", Value: "v", CreatedAt: base}},
	}); err != nil {
		t.Fatal(err)
	}

	handler := httpapi.New(db)
	for _, tc := range []struct{ did, wantBasis string }{
		{"did:plc:start", "start"},
		{"did:plc:retained", "retained"},
		{"did:plc:unknown", "unknown"},
	} {
		resp := request(handler, http.MethodGet, getOriginBackfillPath+"?origin="+url.QueryEscape(tc.did))
		var page struct {
			Origins []struct {
				DID          string `json:"did"`
				HistoryBasis string `json:"historyBasis"`
			} `json:"origins"`
		}
		if err := json.Unmarshal(resp.Body.Bytes(), &page); err != nil {
			t.Fatal(err)
		}
		if resp.Code != http.StatusOK || len(page.Origins) != 1 || page.Origins[0].HistoryBasis != tc.wantBasis {
			t.Fatalf("origin %s = %d %s, want basis %q", tc.did, resp.Code, resp.Body, tc.wantBasis)
		}
	}

	expectXRPCError(t, handler, http.MethodGet, getOriginBackfillPath+"?origin=did:plc:missing", http.StatusNotFound, "OriginNotFound")
	expectXRPCError(t, handler, http.MethodGet, getOriginBackfillPath+"?origin=did:plc:start&limit=1", http.StatusBadRequest, "InvalidRequest")
	expectXRPCError(t, handler, http.MethodGet, getOriginBackfillPath+"?origin=did:plc:start&cursor=x", http.StatusBadRequest, "InvalidRequest")
	expectXRPCError(t, handler, http.MethodGet, getLabelerPath+"?labeler=did:plc:missing", http.StatusNotFound, "LabelerNotFound")
	// Regression: repeated cursor parameter on getLabeledRecords returns InvalidRequest.
	expectXRPCError(t, handler, http.MethodGet, getLabeledRecordsPath+"?did=did:plc:start&cursor=a&cursor=b", http.StatusBadRequest, "InvalidRequest")
	expectXRPCError(t, handler, http.MethodGet, getRepoCollectionsPath+"?did=bad-did", http.StatusBadRequest, "InvalidRequest")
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

func (reader failingReader) ListLabeledRecords(context.Context, store.RecordQuery) ([]store.IndexedRecord, *store.RecordPosition, error) {
	return nil, nil, reader.err
}

func (reader failingReader) ListLabeledAccounts(context.Context, store.AccountQuery) ([]store.LabeledAccount, *store.AccountPosition, error) {
	return nil, nil, reader.err
}

func (reader failingReader) ListActiveTargets(context.Context, store.TargetQuery) ([]store.ActiveTarget, *store.TargetPosition, error) {
	return nil, nil, reader.err
}

func (reader failingReader) ListLabelerValues(context.Context, store.LabelerValueQuery) ([]store.LabelerValue, *store.LabelerValuePosition, error) {
	return nil, nil, reader.err
}

func (reader failingReader) ListRepoCollections(context.Context, string, bool) ([]store.CollectionCount, error) {
	return nil, reader.err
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

func (reader failingReader) Stats(context.Context) (store.Stats, error) {
	return store.Stats{Relay: reader.state}, reader.err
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

func TestGetLabeledAccountsEndpoint(t *testing.T) {
	ctx := t.Context()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	base := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	if err := db.ApplyFrame(ctx, store.Frame{
		Sequence: 1, ReceivedAt: base,
		Events: []store.Event{
			{UpstreamSequence: 1, BatchPosition: 0, LabelerDID: "did:plc:northsky", SubjectURI: "did:plc:a1", Value: "harassment", CreatedAt: base},
			{UpstreamSequence: 2, BatchPosition: 1, LabelerDID: "did:plc:northsky", SubjectURI: "at://did:plc:a1/app.bsky.actor.profile/self", Value: "harassment", Negated: true, CreatedAt: base.Add(time.Minute)},
			{UpstreamSequence: 3, BatchPosition: 2, LabelerDID: "did:plc:northsky", SubjectURI: "did:plc:a2", Value: "harassment", CreatedAt: base.Add(2 * time.Minute)},
			{UpstreamSequence: 4, BatchPosition: 3, LabelerDID: "did:plc:northsky", SubjectURI: "did:plc:a2", Value: "harassment", Negated: true, CreatedAt: base.Add(3 * time.Minute)},
			{UpstreamSequence: 5, BatchPosition: 4, LabelerDID: "did:plc:northsky", SubjectURI: "at://did:plc:a3/app.bsky.feed.post/p1", Value: "harassment", CreatedAt: base.Add(4 * time.Minute)},
		},
	}); err != nil {
		t.Fatal(err)
	}
	handler := httpapi.New(db)
	endpoint := "/xrpc/" + httpapi.GetLabeledAccountsNSID

	// Validation errors.
	expectXRPCError(t, handler, http.MethodGet, endpoint+"?labeler=did:plc:northsky&value=", http.StatusBadRequest, "InvalidRequest")
	expectXRPCError(t, handler, http.MethodGet, endpoint+"?labeler=not-a-did&value=harassment", http.StatusBadRequest, "InvalidRequest")
	expectXRPCError(t, handler, http.MethodGet, endpoint+"?labeler=did:plc:northsky&value=harassment&activeOnly=maybe", http.StatusBadRequest, "InvalidRequest")

	// Ever labeled, page size 1 -> a2 (removed), then a1 (active); a3 (post only) excluded.
	res1 := request(handler, http.MethodGet, endpoint+"?labeler=did:plc:northsky&value=harassment&limit=1")
	if res1.Code != http.StatusOK {
		t.Fatalf("page 1 = %d %s", res1.Code, res1.Body)
	}
	var page1 struct {
		Cursor   string `json:"cursor"`
		Accounts []struct {
			DID    string `json:"did"`
			Status string `json:"status"`
		} `json:"accounts"`
	}
	if err := json.Unmarshal(res1.Body.Bytes(), &page1); err != nil {
		t.Fatal(err)
	}
	if len(page1.Accounts) != 1 || page1.Accounts[0].DID != "did:plc:a2" || page1.Accounts[0].Status != "removed" || page1.Cursor == "" {
		t.Fatalf("page 1 = %+v", page1)
	}

	// Cursor bound to query scope: changing value or activeOnly or reverse rejects cursor.
	expectXRPCError(t, handler, http.MethodGet, endpoint+"?labeler=did:plc:northsky&value=spam&cursor="+page1.Cursor, http.StatusBadRequest, "InvalidCursor")
	expectXRPCError(t, handler, http.MethodGet, endpoint+"?labeler=did:plc:northsky&value=harassment&activeOnly=true&cursor="+page1.Cursor, http.StatusBadRequest, "InvalidCursor")
	expectXRPCError(t, handler, http.MethodGet, endpoint+"?labeler=did:plc:northsky&value=harassment&reverse=true&cursor="+page1.Cursor, http.StatusBadRequest, "InvalidCursor")

	// Page 2 returns a1 (active) with no next cursor.
	res2 := request(handler, http.MethodGet, endpoint+"?labeler=did:plc:northsky&value=harassment&limit=1&cursor="+page1.Cursor)
	if res2.Code != http.StatusOK {
		t.Fatalf("page 2 = %d %s", res2.Code, res2.Body)
	}
	var page2 struct {
		Cursor   string `json:"cursor"`
		Accounts []struct {
			DID    string `json:"did"`
			Status string `json:"status"`
		} `json:"accounts"`
	}
	if err := json.Unmarshal(res2.Body.Bytes(), &page2); err != nil {
		t.Fatal(err)
	}
	if len(page2.Accounts) != 1 || page2.Accounts[0].DID != "did:plc:a1" || page2.Accounts[0].Status != "active" || page2.Cursor != "" {
		t.Fatalf("page 2 = %+v", page2)
	}

	// Active only returns only a1.
	resAct := request(handler, http.MethodGet, endpoint+"?labeler=did:plc:northsky&value=harassment&activeOnly=true")
	if resAct.Code != http.StatusOK {
		t.Fatalf("activeOnly = %d %s", resAct.Code, resAct.Body)
	}
	var actPage struct {
		Accounts []struct {
			DID    string `json:"did"`
			Status string `json:"status"`
		} `json:"accounts"`
	}
	if err := json.Unmarshal(resAct.Body.Bytes(), &actPage); err != nil {
		t.Fatal(err)
	}
	if len(actPage.Accounts) != 1 || actPage.Accounts[0].DID != "did:plc:a1" || actPage.Accounts[0].Status != "active" {
		t.Fatalf("activeOnly = %+v", actPage)
	}
}

func TestGetLabelTargetsEndpoint(t *testing.T) {
	ctx := t.Context()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	base := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	if err := db.ApplyFrame(ctx, store.Frame{
		Sequence: 1, ReceivedAt: base,
		Events: []store.Event{
			{UpstreamSequence: 1, BatchPosition: 0, LabelerDID: "did:plc:northsky", SubjectURI: "did:plc:a1", Value: "harassment", CreatedAt: base},
			{UpstreamSequence: 2, BatchPosition: 1, LabelerDID: "did:plc:northsky", SubjectURI: "at://did:plc:a1/app.bsky.actor.profile/self", Value: "harassment", Negated: true, CreatedAt: base.Add(time.Minute)},
			{UpstreamSequence: 3, BatchPosition: 2, LabelerDID: "did:plc:northsky", SubjectURI: "at://did:plc:a2/app.bsky.feed.post/p1", SubjectCID: "bafy1", Value: "harassment", CreatedAt: base.Add(2 * time.Minute)},
			{UpstreamSequence: 4, BatchPosition: 3, LabelerDID: "did:plc:northsky", SubjectURI: "at://did:plc:a3/app.bsky.graph.list/l1", Value: "harassment", CreatedAt: base.Add(3 * time.Minute)},
			{UpstreamSequence: 5, BatchPosition: 4, LabelerDID: "did:plc:northsky", SubjectURI: "at://did:plc:a4/app.bsky.feed.generator/g1", Value: "harassment", CreatedAt: base.Add(4 * time.Minute)},
		},
	}); err != nil {
		t.Fatal(err)
	}
	handler := httpapi.New(db)
	endpoint := "/xrpc/" + httpapi.GetLabelTargetsNSID

	// Validation errors.
	expectXRPCError(t, handler, http.MethodGet, endpoint+"?labeler=did:plc:northsky&value=harassment&type=invalid", http.StatusBadRequest, "InvalidRequest")
	expectXRPCError(t, handler, http.MethodGet, endpoint+"?labeler=did:plc:northsky&value=harassment&collection=not-an-nsid", http.StatusBadRequest, "InvalidRequest")

	type respShape struct {
		Cursor  string `json:"cursor"`
		Targets []struct {
			Subject    string `json:"subject"`
			SubjectCID string `json:"subjectCid"`
		} `json:"targets"`
	}
	fetch := func(query string) respShape {
		t.Helper()
		res := request(handler, http.MethodGet, endpoint+"?"+query)
		if res.Code != http.StatusOK {
			t.Fatalf("GET ?%s = %d %s", query, res.Code, res.Body)
		}
		var out respShape
		if err := json.Unmarshal(res.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}

	// Default (no filter): all 4 active targets across accounts + all collections.
	all := fetch("labeler=did:plc:northsky&value=harassment")
	if len(all.Targets) != 4 || all.Targets[0].Subject != "at://did:plc:a4/app.bsky.feed.generator/g1" ||
		all.Targets[1].Subject != "at://did:plc:a3/app.bsky.graph.list/l1" ||
		all.Targets[2].Subject != "at://did:plc:a2/app.bsky.feed.post/p1" || all.Targets[2].SubjectCID != "bafy1" ||
		all.Targets[3].Subject != "did:plc:a1" {
		t.Fatalf("all targets = %+v", all)
	}

	// type=account: accounts only.
	acctOnly := fetch("labeler=did:plc:northsky&value=harassment&type=account")
	if len(acctOnly.Targets) != 1 || acctOnly.Targets[0].Subject != "did:plc:a1" {
		t.Fatalf("type=account = %+v", acctOnly)
	}

	// collection=app.bsky.feed.post&collection=app.bsky.graph.list: only those collections.
	postsLists := fetch("labeler=did:plc:northsky&value=harassment&collection=app.bsky.feed.post&collection=app.bsky.graph.list")
	if len(postsLists.Targets) != 2 || postsLists.Targets[0].Subject != "at://did:plc:a3/app.bsky.graph.list/l1" ||
		postsLists.Targets[1].Subject != "at://did:plc:a2/app.bsky.feed.post/p1" {
		t.Fatalf("posts+lists = %+v", postsLists)
	}

	// type=account + collection=app.bsky.feed.post: accounts + posts only.
	acctPosts := fetch("labeler=did:plc:northsky&value=harassment&type=account&collection=app.bsky.feed.post&limit=1")
	if len(acctPosts.Targets) != 1 || acctPosts.Targets[0].Subject != "at://did:plc:a2/app.bsky.feed.post/p1" || acctPosts.Cursor == "" {
		t.Fatalf("acct+posts page 1 = %+v", acctPosts)
	}
	// Cursor rejects changed filter scope.
	expectXRPCError(t, handler, http.MethodGet, endpoint+"?labeler=did:plc:northsky&value=harassment&cursor="+acctPosts.Cursor, http.StatusBadRequest, "InvalidCursor")
	acctPosts2 := fetch("labeler=did:plc:northsky&value=harassment&type=account&collection=app.bsky.feed.post&limit=1&cursor=" + acctPosts.Cursor)
	if len(acctPosts2.Targets) != 1 || acctPosts2.Targets[0].Subject != "did:plc:a1" || acctPosts2.Cursor != "" {
		t.Fatalf("acct+posts page 2 = %+v", acctPosts2)
	}
}

func TestGetLabelerValuesEndpoint(t *testing.T) {
	ctx := t.Context()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	base := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	if err := db.ApplyFrame(ctx, store.Frame{
		Sequence: 1, ReceivedAt: base,
		Events: []store.Event{
			{UpstreamSequence: 1, BatchPosition: 0, LabelerDID: "did:plc:northsky", SubjectURI: "did:plc:a1", Value: "harassment", CreatedAt: base},
			{UpstreamSequence: 2, BatchPosition: 1, LabelerDID: "did:plc:northsky", SubjectURI: "at://did:plc:a1/app.bsky.feed.post/p1", Value: "harassment", CreatedAt: base.Add(2 * time.Minute)},
			{UpstreamSequence: 3, BatchPosition: 2, LabelerDID: "did:plc:northsky", SubjectURI: "did:plc:a1", Value: "harassment", Negated: true, CreatedAt: base.Add(3 * time.Minute)},
			{UpstreamSequence: 4, BatchPosition: 3, LabelerDID: "did:plc:northsky", SubjectURI: "at://did:plc:a2/app.bsky.graph.list/l1", Value: "!hide", CreatedAt: base.Add(time.Minute)},
		},
	}); err != nil {
		t.Fatal(err)
	}
	handler := httpapi.New(db)
	endpoint := "/xrpc/" + httpapi.GetLabelerValuesNSID

	expectXRPCError(t, handler, http.MethodGet, endpoint+"?labeler=not-a-did", http.StatusBadRequest, "InvalidRequest")

	type respShape struct {
		Cursor string `json:"cursor"`
		Values []struct {
			Value        string `json:"value"`
			AppliedCount int64  `json:"appliedCount"`
			NegatedCount int64  `json:"negatedCount"`
		} `json:"values"`
	}
	fetch := func(query string) respShape {
		t.Helper()
		res := request(handler, http.MethodGet, endpoint+"?"+query)
		if res.Code != http.StatusOK {
			t.Fatalf("GET ?%s = %d %s", query, res.Code, res.Body)
		}
		var out respShape
		if err := json.Unmarshal(res.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}

	p1 := fetch("labeler=did:plc:northsky&limit=1")
	if len(p1.Values) != 1 || p1.Values[0].Value != "harassment" ||
		p1.Values[0].AppliedCount != 2 || p1.Values[0].NegatedCount != 1 || p1.Cursor == "" {
		t.Fatalf("page 1 = %+v", p1)
	}
	// Cursor rejects a different labeler.
	expectXRPCError(t, handler, http.MethodGet, endpoint+"?labeler=did:plc:other&cursor="+p1.Cursor, http.StatusBadRequest, "InvalidCursor")

	p2 := fetch("labeler=did:plc:northsky&limit=1&cursor=" + p1.Cursor)
	if len(p2.Values) != 1 || p2.Values[0].Value != "!hide" ||
		p2.Values[0].AppliedCount != 1 || p2.Values[0].NegatedCount != 0 || p2.Cursor != "" {
		t.Fatalf("page 2 = %+v", p2)
	}

	// Unknown labeler returns empty list.
	empty := fetch("labeler=did:plc:unknown")
	if len(empty.Values) != 0 || empty.Cursor != "" {
		t.Fatalf("unknown labeler = %+v", empty)
	}
}

type blockingReader struct {
	failingReader
	calls   atomic.Int64
	started chan struct{}
	release chan struct{}
}

func (r *blockingReader) ListLabelerValues(context.Context, store.LabelerValueQuery) ([]store.LabelerValue, *store.LabelerValuePosition, error) {
	if r.calls.Add(1) == 1 {
		close(r.started)
	}
	<-r.release
	return []store.LabelerValue{{
		Value:            "spam",
		AppliedCount:     10,
		FirstSeenAt:      time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		LatestActivityAt: time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC),
	}}, nil, nil
}

func TestSingleflightCoalescingAndCacheHeaders(t *testing.T) {
	reader := &blockingReader{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	handler := httpapi.New(reader)

	const callers = 20
	var wg sync.WaitGroup
	results := make([]*httptest.ResponseRecorder, callers)
	for i := range callers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			// Vary parameter ordering to verify canonical flight keys coalesce identically.
			path := "/xrpc/" + httpapi.GetLabelerValuesNSID + "?labeler=did:plc:northsky&limit=10"
			if idx%2 == 1 {
				path = "/xrpc/" + httpapi.GetLabelerValuesNSID + "?limit=10&labeler=did:plc:northsky"
			}
			results[idx] = request(handler, http.MethodGet, path)
		}(i)
	}

	<-reader.started
	time.Sleep(25 * time.Millisecond)
	close(reader.release)
	wg.Wait()

	if got := reader.calls.Load(); got != 1 {
		t.Fatalf("coalesced reader calls = %d, want 1", got)
	}
	for i, rec := range results {
		if rec.Code != http.StatusOK {
			t.Fatalf("caller %d status = %d %s", i, rec.Code, rec.Body)
		}
		if cc := rec.Header().Get("Cache-Control"); !strings.HasPrefix(cc, "public, ") {
			t.Fatalf("caller %d Cache-Control = %q, want public", i, cc)
		}
		if rec.Body.String() != results[0].Body.String() {
			t.Fatalf("caller %d body mismatch", i)
		}
	}

	// /healthz and error responses must remain no-store.
	if cc := request(handler, http.MethodGet, "/healthz").Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("/healthz Cache-Control = %q, want no-store", cc)
	}
	if cc := request(handler, http.MethodGet, "/xrpc/"+httpapi.GetLabelerValuesNSID+"?labeler=bad").Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("error Cache-Control = %q, want no-store", cc)
	}
}

func TestUIAndStatsEndpoints(t *testing.T) {
	ctx := t.Context()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	handler := httpapi.New(db)

	// Root serves embedded HTML UI.
	root := request(handler, http.MethodGet, "/")
	if root.Code != http.StatusOK || !strings.Contains(root.Header().Get("Content-Type"), "text/html") {
		t.Fatalf("GET / = %d %v", root.Code, root.Header())
	}
	// Unknown paths still return JSON 404.
	expectError(t, handler, http.MethodGet, "/nowhere", http.StatusNotFound, "not_found")
	// /stats returns live JSON summary with public caching.
	statsRes := request(handler, http.MethodGet, "/stats")
	if statsRes.Code != http.StatusOK || !strings.HasPrefix(statsRes.Header().Get("Cache-Control"), "public, ") {
		t.Fatalf("GET /stats = %d %v %s", statsRes.Code, statsRes.Header(), statsRes.Body)
	}
	var body struct {
		Status        string `json:"status"`
		DatabaseBytes int64  `json:"databaseBytes"`
	}
	if err := json.Unmarshal(statsRes.Body.Bytes(), &body); err != nil || body.Status != "ok" || body.DatabaseBytes <= 0 {
		t.Fatalf("/stats body = %s, err=%v", statsRes.Body, err)
	}
}
