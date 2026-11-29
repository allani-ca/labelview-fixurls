package httpapi_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"labelview/internal/httpapi"
	"labelview/internal/store"
)

func TestHTTPAPIPaginationAndCursorIsolationProperty(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		ctx := context.Background()
		db, err := store.Open(ctx, ":memory:")
		if err != nil {
			rt.Fatal(err)
		}
		defer func() { _ = db.Close() }()

		labelers := []string{"did:plc:lbla", "did:plc:lblb", "did:web:lblc.example"}
		repos := []string{"did:plc:alice", "did:plc:bob"}
		collections := []string{"app.bsky.feed.post", "app.bsky.graph.list", "sh.tangled.repo"}
		var lblRows []store.Labeler
		var origRows []store.Origin
		for _, d := range labelers {
			lblRows = append(lblRows, store.Labeler{DID: d, Enabled: true, Declarations: []string{"app.bsky.labeler.service"}})
			origRows = append(origRows, store.Origin{DID: d})
		}
		if err := db.UpsertLabelers(ctx, lblRows); err != nil {
			rt.Fatal(err)
		}
		if err := db.UpsertOrigins(ctx, origRows); err != nil {
			rt.Fatal(err)
		}

		// Seed random events across labelers, account DIDs, profile records, and multiple collections.
		nEvents := rapid.IntRange(2, 25).Draw(rt, "nEvents")
		type seedEv struct {
			labeler string
			subject string
			value   string
			ts      time.Time
		}
		var seeded []seedEv
		base := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
		for i := range nEvents {
			lbl := rapid.SampledFrom(labelers).Draw(rt, fmt.Sprintf("e%d.lbl", i))
			repo := rapid.SampledFrom(repos).Draw(rt, fmt.Sprintf("e%d.repo", i))
			var subj string
			switch rapid.IntRange(0, 3).Draw(rt, fmt.Sprintf("e%d.kind", i)) {
			case 0:
				subj = repo
			case 1:
				subj = "at://" + repo + "/app.bsky.actor.profile/self"
			default:
				col := rapid.SampledFrom(collections).Draw(rt, fmt.Sprintf("e%d.col", i))
				rk := fmt.Sprintf("r%d", rapid.IntRange(1, 5).Draw(rt, fmt.Sprintf("e%d.rk", i)))
				subj = fmt.Sprintf("at://%s/%s/%s", repo, col, rk)
			}
			ts := base.Add(time.Duration(rapid.IntRange(0, 10).Draw(rt, fmt.Sprintf("e%d.dt", i))) * time.Second)
			val := fmt.Sprintf("v%d", i)
			if err := db.ApplyFrame(ctx, store.Frame{
				Sequence: int64(i + 1), ReceivedAt: base,
				Events: []store.Event{{
					UpstreamSequence: int64(i + 1), LabelerDID: lbl, SubjectURI: subj,
					Value: val, CreatedAt: ts,
				}},
			}); err != nil {
				rt.Fatal(err)
			}
			seeded = append(seeded, seedEv{labeler: lbl, subject: subj, value: val, ts: ts})
		}

		// Enrich half of queued records as live, some as deleted, and leave others unresolved (zero-lag).
		due, err := db.DueRecords(ctx, time.Now().Add(time.Minute), 100)
		if err != nil {
			rt.Fatal(err)
		}
		deletedURIs := map[string]bool{}
		var lookups []store.RecordLookupResult
		for i, uri := range due {
			switch rapid.IntRange(0, 2).Draw(rt, fmt.Sprintf("enrich%d", i)) {
			case 0: // live with createdAt
				ts := base.Add(time.Duration(i) * time.Minute).Format(time.RFC3339)
				lookups = append(lookups, store.RecordLookupResult{
					URI: uri, Status: store.RecordLookupLive,
					CID: fmt.Sprintf("bafy%d", i), CreatedAt: ts, SortKey: ts,
					Next: time.Now().Add(24 * time.Hour),
				})
			case 1: // confirmed deleted
				deletedURIs[uri] = true
				lookups = append(lookups, store.RecordLookupResult{
					URI: uri, Status: store.RecordLookupDeleted,
					Next: time.Now().Add(24 * time.Hour),
				})
			default: // leave unresolved (tests zero-lag visibility)
			}
		}
		if err := db.SaveRecordLookups(ctx, lookups); err != nil {
			rt.Fatal(err)
		}

		handler := httpapi.New(db)
		limit := rapid.IntRange(1, 6).Draw(rt, "limit")

		// 1. Paginate getLabelerEvents and interleave a newer arrival mid-pagination.
		targetLbl := labelers[0]
		var wantLblVals []string
		for _, s := range seeded {
			if s.labeler == targetLbl {
				wantLblVals = append(wantLblVals, s.value)
			}
		}
		var gotLblVals []string
		var firstLblCursor string
		cursor := ""
		insertedNew := false
		for {
			q := url.Values{"labeler": {targetLbl}, "limit": {fmt.Sprint(limit)}}
			if cursor != "" {
				q.Set("cursor", cursor)
			}
			resp := request(handler, http.MethodGet, "/xrpc/"+httpapi.GetLabelerEventsNSID+"?"+q.Encode())
			if resp.Code != http.StatusOK {
				rt.Fatalf("getLabelerEvents = %d %s", resp.Code, resp.Body)
			}
			var body struct {
				Events []struct {
					Value string `json:"value"`
				} `json:"events"`
				Cursor string `json:"cursor"`
			}
			if err := json.Unmarshal(resp.Body.Bytes(), &body); err != nil {
				rt.Fatal(err)
			}
			for _, e := range body.Events {
				gotLblVals = append(gotLblVals, e.Value)
			}
			if body.Cursor == "" {
				break
			}
			if !insertedNew {
				firstLblCursor = body.Cursor
				insertedNew = true
				if err := db.ApplyFrame(ctx, store.Frame{
					Sequence: int64(nEvents + 100), ReceivedAt: base.Add(time.Hour),
					Events: []store.Event{{
						UpstreamSequence: 9999, LabelerDID: targetLbl, SubjectURI: "did:plc:other",
						Value: "mid-page-new", CreatedAt: base.Add(time.Hour),
					}},
				}); err != nil {
					rt.Fatal(err)
				}
			}
			cursor = body.Cursor
		}
		slices.Sort(gotLblVals)
		slices.Sort(wantLblVals)
		if !slices.Equal(gotLblVals, wantLblVals) {
			rt.Fatalf("getLabelerEvents vals = %v, want %v", gotLblVals, wantLblVals)
		}

		// 2. getSubjectEvents with repeatable labeler filter + reverse ordering.
		repo := repos[0]
		profile := "at://" + repo + "/app.bsky.actor.profile/self"
		filterLbls := []string{labelers[0], labelers[1]}
		var wantSubjVals []string
		for _, s := range seeded {
			if (s.subject == repo || s.subject == profile) && slices.Contains(filterLbls, s.labeler) {
				wantSubjVals = append(wantSubjVals, s.value)
			}
		}
		reverse := rapid.Bool().Draw(rt, "subjReverse")
		var gotSubjVals []string
		cursor = ""
		for {
			q := url.Values{"subject": {repo}, "limit": {fmt.Sprint(limit)}}
			for _, l := range filterLbls {
				q.Add("labeler", l)
			}
			if reverse {
				q.Set("reverse", "true")
			}
			if cursor != "" {
				q.Set("cursor", cursor)
			}
			resp := request(handler, http.MethodGet, "/xrpc/"+httpapi.GetSubjectEventsNSID+"?"+q.Encode())
			if resp.Code != http.StatusOK {
				rt.Fatalf("getSubjectEvents = %d %s", resp.Code, resp.Body)
			}
			var body struct {
				Events []struct {
					Value string `json:"value"`
				} `json:"events"`
				Cursor string `json:"cursor"`
			}
			if err := json.Unmarshal(resp.Body.Bytes(), &body); err != nil {
				rt.Fatal(err)
			}
			for _, e := range body.Events {
				gotSubjVals = append(gotSubjVals, e.Value)
			}
			if body.Cursor == "" {
				break
			}
			cursor = body.Cursor
		}
		slices.Sort(gotSubjVals)
		slices.Sort(wantSubjVals)
		if !slices.Equal(gotSubjVals, wantSubjVals) {
			rt.Fatalf("getSubjectEvents filtered vals = %v, want %v", gotSubjVals, wantSubjVals)
		}

		// 3. Cross-method and cross-target cursor rejection.
		if firstLblCursor != "" {
			for _, badPath := range []string{
				"/xrpc/" + httpapi.GetLabelerEventsNSID + "?labeler=" + url.QueryEscape(labelers[1]) + "&cursor=" + url.QueryEscape(firstLblCursor),
				"/xrpc/" + httpapi.GetSubjectEventsNSID + "?subject=" + url.QueryEscape(targetLbl) + "&cursor=" + url.QueryEscape(firstLblCursor),
				"/xrpc/" + httpapi.GetLabeledRecordsNSID + "?did=" + url.QueryEscape(repo) + "&cursor=" + url.QueryEscape(firstLblCursor),
				"/xrpc/" + httpapi.GetLabelersNSID + "?cursor=" + url.QueryEscape(firstLblCursor),
				"/xrpc/" + httpapi.GetOriginBackfillNSID + "?cursor=" + url.QueryEscape(firstLblCursor),
			} {
				resp := request(handler, http.MethodGet, badPath)
				if resp.Code != http.StatusBadRequest || !strings.Contains(resp.Body.String(), `"InvalidCursor"`) {
					rt.Fatalf("cross-scope cursor accepted on %s: %d %s", badPath, resp.Code, resp.Body)
				}
			}
		}

		// 4. Paginate getLabeledRecords (with optional collection, includeDeleted, reverse)
		// and cross-check against getRepoCollections counts.
		includeDeleted := rapid.Bool().Draw(rt, "includeDeleted")
		recReverse := rapid.Bool().Draw(rt, "recReverse")
		var gotRecURIs []string
		cursor = ""
		for {
			q := url.Values{"did": {repo}, "limit": {fmt.Sprint(limit)}}
			if includeDeleted {
				q.Set("includeDeleted", "true")
			}
			if recReverse {
				q.Set("reverse", "true")
			}
			if cursor != "" {
				q.Set("cursor", cursor)
			}
			resp := request(handler, http.MethodGet, "/xrpc/"+httpapi.GetLabeledRecordsNSID+"?"+q.Encode())
			if resp.Code != http.StatusOK {
				rt.Fatalf("getLabeledRecords = %d %s", resp.Code, resp.Body)
			}
			var body struct {
				Records []struct {
					URI        string `json:"uri"`
					DID        string `json:"did"`
					Collection string `json:"collection"`
					Rkey       string `json:"rkey"`
				} `json:"records"`
				Cursor string `json:"cursor"`
			}
			if err := json.Unmarshal(resp.Body.Bytes(), &body); err != nil {
				rt.Fatal(err)
			}
			for _, rec := range body.Records {
				if rec.DID != repo || rec.URI != "at://"+rec.DID+"/"+rec.Collection+"/"+rec.Rkey {
					rt.Fatalf("malformed record locator %+v", rec)
				}
				gotRecURIs = append(gotRecURIs, rec.URI)
			}
			if body.Cursor == "" {
				break
			}
			cursor = body.Cursor
		}
		var wantRecURIs []string
		for _, uri := range due {
			if strings.HasPrefix(uri, "at://"+repo+"/") && (includeDeleted || !deletedURIs[uri]) {
				wantRecURIs = append(wantRecURIs, uri)
			}
		}
		slices.Sort(gotRecURIs)
		slices.Sort(wantRecURIs)
		if !slices.Equal(gotRecURIs, wantRecURIs) {
			rt.Fatalf("getLabeledRecords(%s, del=%v) = %v, want %v", repo, includeDeleted, gotRecURIs, wantRecURIs)
		}

		// Verify getRepoCollections sum matches total labeled records for repo.
		colQ := url.Values{"did": {repo}}
		if includeDeleted {
			colQ.Set("includeDeleted", "true")
		}
		colResp := request(handler, http.MethodGet, "/xrpc/"+httpapi.GetRepoCollectionsNSID+"?"+colQ.Encode())
		if colResp.Code != http.StatusOK {
			rt.Fatalf("getRepoCollections = %d %s", colResp.Code, colResp.Body)
		}
		var colBody struct {
			Collections []store.CollectionCount `json:"collections"`
		}
		if err := json.Unmarshal(colResp.Body.Bytes(), &colBody); err != nil {
			rt.Fatal(err)
		}
		var totalCount int64
		for _, c := range colBody.Collections {
			totalCount += c.Count
		}
		if int(totalCount) != len(wantRecURIs) {
			rt.Fatalf("getRepoCollections total = %d, want %d (%+v)", totalCount, len(wantRecURIs), colBody.Collections)
		}

		// 5. Duplicate cursor parameter returns InvalidRequest across all paginated methods.
		for _, dupPath := range []string{
			"/xrpc/" + httpapi.GetLabelersNSID + "?cursor=a&cursor=b",
			"/xrpc/" + httpapi.GetLabelerEventsNSID + "?labeler=" + url.QueryEscape(targetLbl) + "&cursor=a&cursor=b",
			"/xrpc/" + httpapi.GetSubjectEventsNSID + "?subject=" + url.QueryEscape(repo) + "&cursor=a&cursor=b",
			"/xrpc/" + httpapi.GetLabeledRecordsNSID + "?did=" + url.QueryEscape(repo) + "&cursor=a&cursor=b",
			"/xrpc/" + httpapi.GetOriginBackfillNSID + "?cursor=a&cursor=b",
		} {
			resp := request(handler, http.MethodGet, dupPath)
			if resp.Code != http.StatusBadRequest || !strings.Contains(resp.Body.String(), `"InvalidRequest"`) {
				rt.Fatalf("duplicate cursor on %s = %d %s, want 400 InvalidRequest", dupPath, resp.Code, resp.Body)
			}
		}
	})
}

func FuzzXRPCRequest(f *testing.F) {
	seeds := [][2]string{
		{httpapi.GetLabelersNSID, "limit=10"},
		{httpapi.GetLabelerNSID, "labeler=did:plc:a"},
		{httpapi.GetLabelerEventsNSID, "labeler=did:plc:a&cursor=bad"},
		{httpapi.GetSubjectEventsNSID, "subject=at://did:plc:a/app.bsky.feed.post/1&labeler=did:plc:b&reverse=true"},
		{httpapi.GetLabeledRecordsNSID, "did=did:plc:a&collection=app.bsky.graph.list&includeDeleted=true&reverse=true"},
		{httpapi.GetRepoCollectionsNSID, "did=did:plc:a&includeDeleted=false"},
		{httpapi.GetOriginBackfillNSID, "origin=did:plc:a&limit=1"},
		{"com.atproto.unknown", "foo=bar"},
	}
	for _, s := range seeds {
		f.Add(s[0], s[1])
	}

	db, err := store.Open(context.Background(), ":memory:")
	if err != nil {
		f.Fatal(err)
	}
	f.Cleanup(func() { _ = db.Close() })
	handler := httpapi.New(db)

	f.Fuzz(func(t *testing.T, method, rawQuery string) {
		if strings.ContainsAny(method, "/?#\r\n") || strings.ContainsAny(rawQuery, "\r\n#") {
			return
		}
		target := "/xrpc/" + url.PathEscape(method)
		if rawQuery != "" {
			target += "?" + rawQuery
		}
		req, err := http.NewRequest(http.MethodGet, "http://example.test"+target, nil)
		if err != nil {
			return
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code >= 500 {
			t.Fatalf("GET %s returned %d: %s", target, rec.Code, rec.Body)
		}
		isRedirect := rec.Code >= 300 && rec.Code < 400
		cacheControl := rec.Header().Get("Cache-Control")
		validCache := (rec.Code == http.StatusOK && strings.HasPrefix(cacheControl, "public, ")) ||
			(rec.Code != http.StatusOK && cacheControl == "no-store")
		if rec.Header().Get("Access-Control-Allow-Origin") != "*" ||
			!validCache ||
			(!isRedirect && rec.Header().Get("Content-Type") != "application/json") {
			t.Fatalf("missing required headers on %s (status %d): %v", target, rec.Code, rec.Header())
		}
	})
}
