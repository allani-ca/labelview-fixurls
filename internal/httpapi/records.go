package httpapi

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"

	"github.com/bluesky-social/indigo/atproto/syntax"

	"labelview/internal/store"
)

func validRecordURI(raw string) bool {
	uri, err := syntax.ParseATURI(raw)
	return err == nil && uri.RecordKey() != ""
}

func validNSID(raw string) bool {
	_, err := syntax.ParseNSID(raw)
	return err == nil
}

func parseOptionalBool(values url.Values, name string) (bool, error) {
	raw, ok := values[name]
	if !ok {
		return false, nil
	}
	if len(raw) != 1 {
		return false, invalidRequest(name + " must appear once")
	}
	parsed, err := strconv.ParseBool(raw[0])
	if err != nil {
		return false, invalidRequest(name + " must be a boolean")
	}
	return parsed, nil
}

func cursorScope(parts ...string) string {
	hasher := sha256.New()
	for _, p := range parts {
		_, _ = hasher.Write([]byte(p))
		_, _ = hasher.Write([]byte{0})
	}
	return base64.RawURLEncoding.EncodeToString(hasher.Sum(nil))
}

type recordCursor struct {
	Scope string `json:"s"`
	store.RecordPosition
}

func (api api) getLabeledRecords(w http.ResponseWriter, r *http.Request) {
	values, err := parseXRPCQuery(r.URL.RawQuery, "did", "collection", "includeDeleted", "reverse", "limit", "cursor")
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	did := values.Get("did")
	if len(values["did"]) != 1 || !validDID(did) {
		writeXRPCFailure(w, invalidRequest("did must be a valid DID"))
		return
	}
	var collection string
	if cols, ok := values["collection"]; ok {
		if len(cols) != 1 || !validNSID(cols[0]) {
			writeXRPCFailure(w, invalidRequest("collection must be a valid NSID"))
			return
		}
		collection = cols[0]
	}
	includeDeleted, err := parseOptionalBool(values, "includeDeleted")
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	reverse, err := parseOptionalBool(values, "reverse")
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	limit, err := parseLimit(values)
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}

	scope := cursorScope(
		GetLabeledRecordsNSID, did, collection,
		strconv.FormatBool(includeDeleted), strconv.FormatBool(reverse),
	)
	var before recordCursor
	if cursors, ok := values["cursor"]; ok {
		if len(cursors) != 1 {
			writeXRPCFailure(w, invalidRequest("cursor must appear once"))
			return
		}
		raw, err := base64.RawURLEncoding.Strict().DecodeString(cursors[0])
		if err != nil || json.Unmarshal(raw, &before) != nil || before.Scope != scope || before.ID <= 0 {
			writeXRPCFailure(w, invalidCursor("cursor is not valid for this query"))
			return
		}
	}

	records, next, err := api.reader.ListLabeledRecords(r.Context(), store.RecordQuery{
		DID:            did,
		Collection:     collection,
		IncludeDeleted: includeDeleted,
		Reverse:        reverse,
		Before:         before.RecordPosition,
		Limit:          limit,
	})
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	response := struct {
		Records []store.IndexedRecord `json:"records"`
		Cursor  string                `json:"cursor,omitempty"`
	}{Records: records}
	if next != nil {
		raw, _ := json.Marshal(recordCursor{Scope: scope, RecordPosition: *next})
		response.Cursor = base64.RawURLEncoding.EncodeToString(raw)
	}
	writeJSON(w, http.StatusOK, response)
}

func (api api) getRepoCollections(w http.ResponseWriter, r *http.Request) {
	values, err := parseXRPCQuery(r.URL.RawQuery, "did", "includeDeleted")
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	did := values.Get("did")
	if len(values["did"]) != 1 || !validDID(did) {
		writeXRPCFailure(w, invalidRequest("did must be a valid DID"))
		return
	}
	includeDeleted, err := parseOptionalBool(values, "includeDeleted")
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	collections, err := api.reader.ListRepoCollections(r.Context(), did, includeDeleted)
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		Collections []store.CollectionCount `json:"collections"`
	}{Collections: collections})
}
