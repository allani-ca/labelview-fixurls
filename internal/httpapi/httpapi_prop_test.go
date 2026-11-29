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
		authors := []string{"did:plc:alice", "did:plc:bob"}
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

		// Seed random events across labelers, account DIDs, profile records, and posts.
		nEvents := rapid.IntRange(1, 25).Draw(rt, "nEvents")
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
			author := rapid.SampledFrom(authors).Draw(rt, fmt.Sprintf("e%d.author", i))
			var subj string
			switch rapid.IntRange(0, 2).Draw(rt, fmt.Sprintf("e%d.kind", i)) {
			case 0:
				subj = author
			case 1:
				subj = "at://" + author + "/app.bsky.actor.profile/self"
			default:
				subj = fmt.Sprintf("at://%s/app.bsky.feed.post/r%d", author, rapid.IntRange(1, 5).Draw(rt, fmt.Sprintf("e%d.rk", i)))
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

		// Resolve all queued posts with distinct creation timestamps.
		due, err := db.DuePosts(ctx, time.Now().Add(time.Minute), 100)
		if err != nil {
			rt.Fatal(err)
		}
		lookups := make([]store.PostLookupResult, len(due))
		for i, uri := range due {
			ts := base.Add(time.Duration(i) * time.Minute).Format(time.RFC3339)
			lookups[i] = store.PostLookupResult{
				URI:  uri,
				Post: &store.IndexedPost{URI: uri, CID: fmt.Sprintf("bafy%d", i), CreatedAt: ts},
				Next: time.Now().Add(24 * time.Hour),
			}
		}
		if err := db.SavePostLookups(ctx, lookups); err != nil {
			rt.Fatal(err)
		}

		handler := httpapi.New(db)
		limit := rapid.IntRange(1, 7).Draw(rt, "limit")

		// 1. Paginate getLabelerEvents and interleave a brand-new arrival after page 1.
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
				// Insert a strictly newer event mid-pagination: cursor must not shift or duplicate.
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

		// 2. Cross-method and cross-target cursor rejection.
		if firstLblCursor != "" {
			for _, badPath := range []string{
				"/xrpc/" + httpapi.GetLabelerEventsNSID + "?labeler=" + url.QueryEscape(labelers[1]) + "&cursor=" + url.QueryEscape(firstLblCursor),
				"/xrpc/" + httpapi.GetSubjectEventsNSID + "?subject=" + url.QueryEscape(targetLbl) + "&cursor=" + url.QueryEscape(firstLblCursor),
				"/xrpc/" + httpapi.GetLabeledPostsNSID + "?author=" + url.QueryEscape(authors[0]) + "&cursor=" + url.QueryEscape(firstLblCursor),
				"/xrpc/" + httpapi.GetLabelersNSID + "?cursor=" + url.QueryEscape(firstLblCursor),
				"/xrpc/" + httpapi.GetOriginBackfillNSID + "?cursor=" + url.QueryEscape(firstLblCursor),
			} {
				resp := request(handler, http.MethodGet, badPath)
				if resp.Code != http.StatusBadRequest || !strings.Contains(resp.Body.String(), `"InvalidCursor"`) {
					rt.Fatalf("cross-scope cursor accepted on %s: %d %s", badPath, resp.Code, resp.Body)
				}
			}
		}

		// 3. Paginate getLabeledPosts and verify duplicate cursor param returns InvalidRequest.
		author := authors[0]
		var gotPosts []string
		cursor = ""
		for {
			q := url.Values{"author": {author}, "limit": {fmt.Sprint(limit)}}
			if cursor != "" {
				q.Set("cursor", cursor)
			}
			resp := request(handler, http.MethodGet, "/xrpc/"+httpapi.GetLabeledPostsNSID+"?"+q.Encode())
			if resp.Code != http.StatusOK {
				rt.Fatalf("getLabeledPosts = %d %s", resp.Code, resp.Body)
			}
			var body struct {
				Posts []struct {
					URI string `json:"uri"`
				} `json:"posts"`
				Cursor string `json:"cursor"`
			}
			if err := json.Unmarshal(resp.Body.Bytes(), &body); err != nil {
				rt.Fatal(err)
			}
			for _, p := range body.Posts {
				gotPosts = append(gotPosts, p.URI)
			}
			if body.Cursor == "" {
				break
			}
			cursor = body.Cursor
		}
		var wantPosts []string
		for _, uri := range due {
			if strings.HasPrefix(uri, "at://"+author+"/") {
				wantPosts = append(wantPosts, uri)
			}
		}
		slices.Sort(gotPosts)
		slices.Sort(wantPosts)
		if !slices.Equal(gotPosts, wantPosts) {
			rt.Fatalf("getLabeledPosts(%s) = %v, want %v", author, gotPosts, wantPosts)
		}

		// 4. Duplicate cursor parameter must return InvalidRequest consistently across all paginated methods.
		for _, dupPath := range []string{
			"/xrpc/" + httpapi.GetLabelersNSID + "?cursor=a&cursor=b",
			"/xrpc/" + httpapi.GetLabelerEventsNSID + "?labeler=" + url.QueryEscape(targetLbl) + "&cursor=a&cursor=b",
			"/xrpc/" + httpapi.GetSubjectEventsNSID + "?subject=" + url.QueryEscape(author) + "&cursor=a&cursor=b",
			"/xrpc/" + httpapi.GetLabeledPostsNSID + "?author=" + url.QueryEscape(author) + "&cursor=a&cursor=b",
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
		{httpapi.GetSubjectEventsNSID, "subject=at://did:plc:a/app.bsky.feed.post/1"},
		{httpapi.GetLabeledPostsNSID, "author=did:plc:a&cursor=a&cursor=b"},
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
		if rec.Header().Get("Access-Control-Allow-Origin") != "*" ||
			rec.Header().Get("Cache-Control") != "no-store" ||
			(!isRedirect && rec.Header().Get("Content-Type") != "application/json") {
			t.Fatalf("missing required headers on %s (status %d): %v", target, rec.Code, rec.Header())
		}
	})
}
