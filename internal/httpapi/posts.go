package httpapi

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"

	"labelview/internal/store"
)

func validRecordURI(raw string) bool {
	uri, err := syntax.ParseATURI(raw)
	return err == nil && uri.RecordKey() != ""
}

func cursorScope(method, target string) string {
	sum := sha256.Sum256([]byte(method + " " + target))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

type postCursor struct {
	Scope string
	store.PostPosition
}

func (api api) getLabeledPosts(w http.ResponseWriter, r *http.Request) {
	values, err := parseXRPCQuery(r.URL.RawQuery, "author", "limit", "cursor")
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	author := values.Get("author")
	if len(values["author"]) != 1 || !validDID(author) {
		writeXRPCFailure(w, invalidRequest("author must be a DID"))
		return
	}
	limit, err := parseLimit(values)
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	scope := cursorScope(GetLabeledPostsNSID, author)
	var before postCursor
	if cursors, ok := values["cursor"]; ok {
		if len(cursors) != 1 {
			writeXRPCFailure(w, invalidRequest("cursor must appear once"))
			return
		}
		raw, err := base64.RawURLEncoding.Strict().DecodeString(cursors[0])
		if err != nil || json.Unmarshal(raw, &before) != nil || before.Scope != scope || before.ID <= 0 {
			writeXRPCFailure(w, invalidCursor("invalid labeled posts cursor"))
			return
		}
		if _, err := time.Parse(time.RFC3339, before.CreatedAt); err != nil {
			writeXRPCFailure(w, invalidCursor("invalid post date"))
			return
		}
	}
	posts, next, err := api.reader.ListLabeledPosts(r.Context(), author, before.PostPosition, limit)
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	response := struct {
		Posts  []store.IndexedPost `json:"posts"`
		Cursor string              `json:"cursor,omitempty"`
	}{Posts: posts}
	if next != nil {
		raw, _ := json.Marshal(postCursor{Scope: scope, PostPosition: *next})
		response.Cursor = base64.RawURLEncoding.EncodeToString(raw)
	}
	writeJSON(w, http.StatusOK, response)
}
