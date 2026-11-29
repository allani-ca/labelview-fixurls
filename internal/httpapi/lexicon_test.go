package httpapi_test

import (
	"encoding/base64"
	"encoding/json"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"labelview/internal/httpapi"
	"labelview/internal/store"
)

// committedMethods are the XRPC query lexicons the handler must implement.
var committedMethods = []string{
	httpapi.GetSubjectEventsNSID,
	httpapi.GetLabeledRecordsNSID,
	httpapi.GetLabeledAccountsNSID,
	httpapi.GetLabelTargetsNSID,
	httpapi.GetRepoCollectionsNSID,
	httpapi.GetLabelerNSID,
	httpapi.GetLabelersNSID,
	httpapi.GetLabelerEventsNSID,
	httpapi.GetLabelerValuesNSID,
	httpapi.GetOriginBackfillNSID,
}

// emittedErrors maps each method to every typed error name its handler can
// return; each must be declared in the method's lexicon.
var emittedErrors = map[string][]string{
	httpapi.GetSubjectEventsNSID:   {"InvalidCursor", "InvalidRequest", "InternalServerError"},
	httpapi.GetLabeledRecordsNSID:  {"InvalidCursor", "InvalidRequest", "InternalServerError"},
	httpapi.GetLabeledAccountsNSID: {"InvalidCursor", "InvalidRequest", "InternalServerError"},
	httpapi.GetLabelTargetsNSID:    {"InvalidCursor", "InvalidRequest", "InternalServerError"},
	httpapi.GetRepoCollectionsNSID: {"InvalidRequest", "InternalServerError"},
	httpapi.GetLabelerNSID:         {"InvalidRequest", "LabelerNotFound", "InternalServerError"},
	httpapi.GetLabelersNSID:        {"InvalidRequest", "InvalidCursor", "InternalServerError"},
	httpapi.GetLabelerEventsNSID:   {"InvalidRequest", "InvalidCursor", "LabelerNotFound", "InternalServerError"},
	httpapi.GetLabelerValuesNSID:   {"InvalidRequest", "InvalidCursor", "InternalServerError"},
	httpapi.GetOriginBackfillNSID:  {"InvalidRequest", "InvalidCursor", "OriginNotFound", "InternalServerError"},
}

type lexiconDocument struct {
	ID   string          `json:"id"`
	Defs json.RawMessage `json:"defs"`
}

func loadLexicons(t *testing.T) map[string]map[string]any {
	t.Helper()
	root := filepath.Join("..", "..", "lexicon")
	lexicons := make(map[string]map[string]any)
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() || !strings.HasSuffix(path, ".json") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var document lexiconDocument
		if err := json.Unmarshal(raw, &document); err != nil {
			t.Errorf("%s: %v", path, err)
			return nil
		}
		if document.ID == "" {
			t.Errorf("%s: missing lexicon id", path)
			return nil
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if want := strings.ReplaceAll(strings.TrimSuffix(relative, ".json"), string(filepath.Separator), "."); want != document.ID {
			t.Errorf("%s: id %q does not match the file path", path, document.ID)
		}
		var fullDocument map[string]any
		if err := json.Unmarshal(raw, &fullDocument); err != nil {
			t.Errorf("%s: %v", path, err)
			return nil
		}
		lexicons[document.ID] = fullDocument
		return nil
	})
	if err != nil {
		t.Fatalf("walk lexicon directory: %v", err)
	}
	if len(lexicons) == 0 {
		t.Fatal("no lexicons committed under lexicon/")
	}
	return lexicons
}

func lexiconDef(t *testing.T, lexicons map[string]map[string]any, nsid, defName string) map[string]any {
	t.Helper()
	document, ok := lexicons[nsid]
	if !ok {
		t.Fatalf("no lexicon %s", nsid)
	}
	defs, _ := document["defs"].(map[string]any)
	def, ok := defs[defName].(map[string]any)
	if !ok {
		t.Fatalf("lexicon %s has no def %q", nsid, defName)
	}
	return def
}

func resolveRef(t *testing.T, lexicons map[string]map[string]any, nsid, ref string) map[string]any {
	t.Helper()
	domain, defName, found := strings.Cut(ref, "#")
	if !found {
		t.Fatalf("lexicon %s: reference %q is missing a def name", nsid, ref)
	}
	if domain == "" {
		domain = nsid
	}
	return lexiconDef(t, lexicons, domain, defName)
}

// validateValue checks a decoded response against a lexicon schema node.
// Lexicon objects are closed: response fields outside the schema are errors.
func validateValue(t *testing.T, lexicons map[string]map[string]any, nsid string, schema map[string]any, value any, where string) {
	t.Helper()
	properties, _ := schema["properties"].(map[string]any)
	switch schema["type"] {
	case "object":
		object, ok := value.(map[string]any)
		if !ok {
			t.Fatalf("%s: expected an object, got %T", where, value)
			return
		}
		for _, name := range asStrings(t, schema["required"]) {
			if _, present := object[name]; !present {
				t.Errorf("%s: required field %q is missing", where, name)
			}
		}
		for field, fieldValue := range object {
			property, ok := properties[field]
			if !ok {
				t.Errorf("%s: field %q is not declared in the lexicon", where, field)
				continue
			}
			validateValue(t, lexicons, nsid, property.(map[string]any), fieldValue, where+"."+field)
		}
	case "array":
		items, ok := value.([]any)
		if !ok {
			t.Fatalf("%s: expected an array, got %T", where, value)
			return
		}
		itemSchema, _ := schema["items"].(map[string]any)
		for i, item := range items {
			validateValue(t, lexicons, nsid, itemSchema, item, where+"["+strconv.Itoa(i)+"]")
		}
	case "ref":
		validateValue(t, lexicons, nsid, resolveRef(t, lexicons, nsid, schema["ref"].(string)), value, where)
	case "integer":
		number, ok := value.(json.Number)
		if !ok {
			t.Fatalf("%s: expected an integer, got %T", where, value)
			return
		}
		if _, err := strconv.ParseInt(number.String(), 10, 64); err != nil {
			t.Errorf("%s: %s is not an integer", where, number.String())
		}
		if minimum, ok := schema["minimum"].(json.Number); ok {
			if got, err := number.Int64(); err != nil || got < int64(minimumValue(t, minimum)) {
				t.Errorf("%s: %s is below the lexicon minimum", where, number.String())
			}
		}
	case "bytes":
		obj, ok := value.(map[string]any)
		text, hasBytes := obj["$bytes"].(string)
		if !ok || !hasBytes || len(obj) != 1 {
			t.Fatalf("%s: invalid bytes object", where)
		}
		if _, err := base64.RawStdEncoding.DecodeString(text); err != nil {
			t.Fatalf("%s: invalid bytes encoding", where)
		}
	case "boolean":
		if _, ok := value.(bool); !ok {
			t.Errorf("%s: expected a boolean, got %T", where, value)
		}
	case "string":
		text, ok := value.(string)
		if !ok {
			t.Errorf("%s: expected a string, got %T", where, value)
			return
		}
		switch schema["format"] {
		case "did":
			if !strings.HasPrefix(text, "did:") || strings.ContainsAny(text, " \t\r\n") {
				t.Errorf("%s: %q is not a DID", where, text)
			}
		case "datetime":
			if _, err := time.Parse(time.RFC3339, text); err != nil {
				t.Errorf("%s: %q is not an RFC 3339 datetime", where, text)
			}
		}
	}
}

func asStrings(t *testing.T, value any) []string {
	t.Helper()
	raw, ok := value.([]any)
	if !ok {
		return nil
	}
	values := make([]string, 0, len(raw))
	for _, item := range raw {
		text, ok := item.(string)
		if !ok {
			t.Fatalf("lexicon list contains a non-string %T", item)
		}
		values = append(values, text)
	}
	return values
}

func minimumValue(t *testing.T, number json.Number) float64 {
	t.Helper()
	value, err := strconv.ParseFloat(number.String(), 64)
	if err != nil {
		t.Fatalf("lexicon minimum %s is not numeric", number.String())
	}
	return value
}

// TestResponsesConformToCommittedLexicons serves seeded data through the real
// handler and validates every response against the lexicon schemas committed
// under lexicon/.
func TestResponsesConformToCommittedLexicons(t *testing.T) {
	lexicons := loadLexicons(t)

	ctx := t.Context()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	base := time.Date(2026, 11, 28, 3, 0, 0, 0, time.UTC)
	upstreamSeq := int64(5000)
	expiry := base.Add(24 * time.Hour)
	if err := db.UpsertLabelers(ctx, []store.Labeler{
		{
			DID: "did:plc:labeler", Endpoint: "https://labeler.example", Source: "directory",
			Enabled: true, CreatedAt: base, UpdatedAt: base.Add(time.Hour),
			LastUpstreamSeq: &upstreamSeq, Declarations: []string{"app.bsky.labeler.service"},
		},
		{DID: "did:plc:bare", Enabled: false},
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.ApplyFrame(ctx, store.Frame{
		Sequence: 980, ReceivedAt: base.Add(time.Minute),
		Events: []store.Event{
			{
				UpstreamSequence: upstreamSeq, BatchPosition: 0, LabelerDID: "did:plc:labeler",
				SubjectURI: "at://did:plc:subject/app.bsky.feed.post/abc", SubjectCID: "bafyreig",
				Value: "spam", Negated: true, CreatedAt: base, ExpiresAt: &expiry,
				Signature: []byte{1, 2, 3, 4}, ReceivedAt: base.Add(time.Minute),
				// The exact original CBOR encoding, preserved and served back.
				RawCBOR: []byte{0xa1, 0x63, 'v', 'a', 'l', 0x64, 's', 'p', 'a', 'm'},
			},
			{
				UpstreamSequence: upstreamSeq, BatchPosition: 1, LabelerDID: "did:plc:labeler",
				SubjectURI: "did:plc:subject2", Value: "impersonation", CreatedAt: base,
				ReceivedAt: base.Add(time.Minute),
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.UpsertOrigins(ctx, []store.Origin{
		{DID: "did:plc:labeler", Endpoint: "https://labeler.example"},
		{DID: "did:plc:bare"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.ApplyOriginFrame(ctx, store.OriginFrame{
		DID: "did:plc:bare", Seq: 3, ReceivedAt: base.Add(2 * time.Minute),
		Events: []store.Event{{
			UpstreamSequence: 3, BatchPosition: 0, LabelerDID: "did:plc:bare",
			SubjectURI: "did:plc:origin-subject", Value: "origin",
			CreatedAt: base, ReceivedAt: base.Add(2 * time.Minute),
		}},
	}); err != nil {
		t.Fatal(err)
	}
	handler := httpapi.New(db)

	requests := map[string]string{
		httpapi.GetSubjectEventsNSID:   "/xrpc/" + httpapi.GetSubjectEventsNSID + "?subject=did:plc:subject2",
		httpapi.GetLabeledRecordsNSID:  "/xrpc/" + httpapi.GetLabeledRecordsNSID + "?did=did:plc:subject",
		httpapi.GetLabeledAccountsNSID: "/xrpc/" + httpapi.GetLabeledAccountsNSID + "?labeler=" + url.QueryEscape("did:plc:labeler") + "&value=impersonation",
		httpapi.GetLabelTargetsNSID:    "/xrpc/" + httpapi.GetLabelTargetsNSID + "?labeler=" + url.QueryEscape("did:plc:labeler") + "&value=impersonation",
		httpapi.GetRepoCollectionsNSID: "/xrpc/" + httpapi.GetRepoCollectionsNSID + "?did=did:plc:subject",
		httpapi.GetLabelerNSID:         "/xrpc/" + httpapi.GetLabelerNSID + "?labeler=" + url.QueryEscape("did:plc:labeler"),
		httpapi.GetLabelersNSID:        "/xrpc/" + httpapi.GetLabelersNSID + "?limit=50",
		httpapi.GetLabelerEventsNSID:   "/xrpc/" + httpapi.GetLabelerEventsNSID + "?labeler=" + url.QueryEscape("did:plc:labeler") + "&limit=50",
		httpapi.GetLabelerValuesNSID:   "/xrpc/" + httpapi.GetLabelerValuesNSID + "?labeler=" + url.QueryEscape("did:plc:labeler") + "&limit=50",
		httpapi.GetOriginBackfillNSID:  "/xrpc/" + httpapi.GetOriginBackfillNSID + "?limit=50",
	}
	for _, nsid := range committedMethods {
		t.Run(nsid, func(t *testing.T) {
			main := lexiconDef(t, lexicons, nsid, "main")
			if main["type"] != "query" {
				t.Fatalf("lexicon %s main def is %v, not a query", nsid, main["type"])
			}
			output, _ := main["output"].(map[string]any)
			if output["encoding"] != "application/json" {
				t.Fatalf("lexicon %s output encoding = %v", nsid, output["encoding"])
			}
			schema, _ := output["schema"].(map[string]any)

			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, requests[nsid], nil))
			if recorder.Code != http.StatusOK {
				t.Fatalf("GET %s = %d %s", requests[nsid], recorder.Code, recorder.Body)
			}
			decoder := json.NewDecoder(strings.NewReader(recorder.Body.String()))
			decoder.UseNumber()
			var body any
			if err := decoder.Decode(&body); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			validateValue(t, lexicons, nsid, schema, body, nsid)

			// The lexicon declares every typed error the handler emits.
			declared := make(map[string]bool)
			for _, entry := range main["errors"].([]any) {
				name := entry.(map[string]any)["name"].(string)
				if strings.ContainsAny(name, " \t\r\n") {
					t.Errorf("lexicon %s error name %q has whitespace", nsid, name)
				}
				declared[name] = true
			}
			for _, name := range emittedErrors[nsid] {
				if !declared[name] {
					t.Errorf("handler emits %s for %s but the lexicon does not declare it", name, nsid)
				}
			}
		})
	}

	// The handler routes every committed query lexicon, and no route exists
	// without a committed lexicon.
	for _, nsid := range committedMethods {
		if _, ok := lexicons[nsid]; !ok {
			t.Errorf("method %s is routed but has no committed lexicon", nsid)
		}
	}
	for id, document := range lexicons {
		defs, _ := document["defs"].(map[string]any)
		main, ok := defs["main"].(map[string]any)
		if !ok || main["type"] != "query" {
			continue
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/xrpc/"+id, nil))
		var body struct {
			Error string `json:"error"`
		}
		if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
			t.Errorf("GET /xrpc/%s: %v", id, err)
			continue
		}
		if body.Error == "MethodNotFound" {
			t.Errorf("lexicon %s is committed but not routed", id)
		}
	}
}

func TestLexiconParametersMatchHandlerValidation(t *testing.T) {
	lexicons := loadLexicons(t)

	for _, nsid := range committedMethods {
		t.Run(nsid, func(t *testing.T) {
			main := lexiconDef(t, lexicons, nsid, "main")
			parameters, _ := main["parameters"].(map[string]any)
			properties, _ := parameters["properties"].(map[string]any)
			declared := make(map[string]bool, len(properties))
			for name := range properties {
				declared[name] = true
			}
			for _, name := range asStrings(t, parameters["required"]) {
				if !declared[name] {
					t.Errorf("lexicon %s requires unknown parameter %q", nsid, name)
				}
				// Dropping a required parameter must be an InvalidRequest.
				expectXRPCError(t, httpapi.New(failingReader{}), http.MethodGet,
					"/xrpc/"+nsid+"?"+dropParameter(t, declared, name), http.StatusBadRequest, "InvalidRequest")
			}
			// Any parameter outside the lexicon must be an InvalidRequest.
			expectXRPCError(t, httpapi.New(failingReader{}), http.MethodGet,
				"/xrpc/"+nsid+"?definitely=unknown", http.StatusBadRequest, "InvalidRequest")
		})
	}

	// The labeler parameter must carry the did format.
	labelerParam := lexiconDef(t, lexicons, httpapi.GetLabelerEventsNSID, "main")["parameters"].(map[string]any)["properties"].(map[string]any)["labeler"].(map[string]any)
	if labelerParam["format"] != "did" {
		t.Errorf("getLabelerEvents labeler parameter format = %v", labelerParam["format"])
	}
}

func dropParameter(t *testing.T, declared map[string]bool, required string) string {
	t.Helper()
	var kept []string
	for name := range declared {
		if name != required {
			kept = append(kept, name+"=x")
		}
	}
	return strings.Join(kept, "&")
}
