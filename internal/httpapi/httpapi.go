// Package httpapi serves labelview's public surface: AT Protocol XRPC query
// methods under /xrpc/, with schemas committed under lexicon/, plus the
// operational /healthz endpoint.
package httpapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	lexutil "github.com/bluesky-social/indigo/lex/util"

	"labelview/internal/store"
)

// XRPC query method NSIDs implemented by this service.
const (
	GetSubjectEventsNSID   = "town.aly.labelview.getSubjectEvents"
	GetLabeledRecordsNSID  = "town.aly.labelview.getLabeledRecords"
	GetLabeledAccountsNSID = "town.aly.labelview.getLabeledAccounts"
	GetLabelTargetsNSID    = "town.aly.labelview.getLabelTargets"
	GetRepoCollectionsNSID = "town.aly.labelview.getRepoCollections"
	GetLabelerNSID         = "town.aly.labelview.getLabeler"
	GetLabelersNSID        = "town.aly.labelview.getLabelers"
	GetLabelerEventsNSID   = "town.aly.labelview.getLabelerEvents"
	GetLabelerValuesNSID   = "town.aly.labelview.getLabelerValues"
	GetOriginBackfillNSID  = "town.aly.labelview.getOriginBackfill"
)

const (
	defaultLimit  = 50
	maxLimit      = 200
	maxQueryBytes = 12 * 1024
)

func validDID(value string) bool { _, err := syntax.ParseDID(value); return err == nil }

// Reader is the storage the API serves.
type Reader interface {
	ListLabeledRecords(context.Context, store.RecordQuery) ([]store.IndexedRecord, *store.RecordPosition, error)
	ListLabeledAccounts(context.Context, store.AccountQuery) ([]store.LabeledAccount, *store.AccountPosition, error)
	ListActiveTargets(context.Context, store.TargetQuery) ([]store.ActiveTarget, *store.TargetPosition, error)
	ListLabelerValues(context.Context, store.LabelerValueQuery) ([]store.LabelerValue, *store.LabelerValuePosition, error)
	ListRepoCollections(context.Context, string, bool) ([]store.CollectionCount, error)
	GetLabeler(context.Context, string) (store.Labeler, bool, error)
	ListLabelers(context.Context, store.LabelerQuery) (store.LabelerPage, error)
	ListEvents(context.Context, store.EventQuery) (store.EventPage, error)
	GetOrigin(context.Context, string) (store.Origin, bool, error)
	ListOrigins(context.Context, store.OriginQuery) (store.OriginPage, error)
	State(context.Context) (store.State, error)
	Stats(context.Context) (store.Stats, error)
}

type api struct {
	reader    Reader
	coalescer *responseCoalescer
}

func New(reader Reader) http.Handler {
	api := api{reader: reader, coalescer: newResponseCoalescer()}
	ui := uiHandler()
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", operationalRead(api.health))
	mux.HandleFunc("/stats", operationalRead(api.stats))
	mux.HandleFunc("/xrpc/{method}", publicRead(api.serveXRPC))
	mux.Handle("/", ui)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Cache-Control", "no-store")
		mux.ServeHTTP(w, r)
	})
}

func (api api) serveXRPC(w http.ResponseWriter, r *http.Request) {
	method := r.PathValue("method")
	key, ok := canonicalFlightKey(method, r.URL.RawQuery)
	if !ok {
		ctx, cancel := context.WithTimeout(r.Context(), queryTimeout)
		defer cancel()
		api.xrpc(w, r.WithContext(ctx))
		return
	}
	resp, completed := api.coalescer.do(r.Context(), key, func() bufferedResponse {
		flightReq, cancel := cloneRequestForFlight(r)
		defer cancel()
		buf := newResponseBuffer()
		api.xrpc(buf, flightReq)
		return buf.finish()
	})
	if !completed {
		return
	}
	writeBuffered(w, method, r, resp)
}

func publicRead(handler http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet, http.MethodHead:
			handler(w, r)
		case http.MethodOptions:
			w.Header().Set("Allow", "GET, HEAD, OPTIONS")
			w.Header().Set("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
			w.WriteHeader(http.StatusNoContent)
		default:
			w.Header().Set("Allow", "GET, HEAD, OPTIONS")
			writeXRPCError(w, http.StatusMethodNotAllowed, "InvalidRequest", "use HTTP GET for query methods")
		}
	}
}

// operationalRead guards non-XRPC operational endpoints, which report errors
// in a private JSON shape rather than the XRPC error format.
func operationalRead(handler http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet, http.MethodHead:
			handler(w, r)
		case http.MethodOptions:
			w.Header().Set("Allow", "GET, HEAD, OPTIONS")
			w.Header().Set("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
			w.WriteHeader(http.StatusNoContent)
		default:
			w.Header().Set("Allow", "GET, HEAD, OPTIONS")
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		}
	}
}

// xrpcError is a typed XRPC failure whose name is declared in the method's
// lexicon.
type xrpcError struct {
	status  int
	name    string
	message string
}

func (err *xrpcError) Error() string { return err.message }

func invalidRequest(message string) error {
	return &xrpcError{status: http.StatusBadRequest, name: "InvalidRequest", message: message}
}

func invalidCursor(message string) error {
	return &xrpcError{status: http.StatusBadRequest, name: "InvalidCursor", message: message}
}

func writeXRPCError(w http.ResponseWriter, status int, name, message string) {
	writeJSON(w, status, struct {
		Error   string `json:"error"`
		Message string `json:"message,omitempty"`
	}{Error: name, Message: message})
}

// writeXRPCFailure reports a typed request error, or a generic internal
// failure that does not leak storage details.
func writeXRPCFailure(w http.ResponseWriter, err error) {
	var requestErr *xrpcError
	if errors.As(err, &requestErr) {
		writeXRPCError(w, requestErr.status, requestErr.name, requestErr.message)
		return
	}
	writeXRPCError(w, http.StatusInternalServerError, "InternalServerError", "storage unavailable")
}

func (api api) xrpc(w http.ResponseWriter, r *http.Request) {
	switch r.PathValue("method") {
	case GetLabelerNSID:
		api.getLabeler(w, r)
	case GetLabelersNSID:
		api.getLabelers(w, r)
	case GetLabelerEventsNSID, GetSubjectEventsNSID:
		api.getEvents(w, r)
	case GetLabeledRecordsNSID:
		api.getLabeledRecords(w, r)
	case GetLabeledAccountsNSID:
		api.getLabeledAccounts(w, r)
	case GetLabelTargetsNSID:
		api.getLabelTargets(w, r)
	case GetLabelerValuesNSID:
		api.getLabelerValues(w, r)
	case GetRepoCollectionsNSID:
		api.getRepoCollections(w, r)
	case GetOriginBackfillNSID:
		api.getOriginBackfill(w, r)
	default:
		writeXRPCError(w, http.StatusNotFound, "MethodNotFound", "method not found")
	}
}

func (api api) getLabeler(w http.ResponseWriter, r *http.Request) {
	values, err := parseXRPCQuery(r.URL.RawQuery, "labeler")
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	did, err := parseLabelerParam(values)
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	labeler, found, err := api.reader.GetLabeler(r.Context(), did)
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	if !found {
		writeXRPCError(w, http.StatusNotFound, "LabelerNotFound", "no labeler with DID "+did)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		Labeler labelerResponse `json:"labeler"`
	}{Labeler: publicLabeler(labeler)})
}

func (api api) getLabelers(w http.ResponseWriter, r *http.Request) {
	values, err := parseXRPCQuery(r.URL.RawQuery, "limit", "cursor")
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	limit, err := parseLimit(values)
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	afterDID := ""
	if cursors, ok := values["cursor"]; ok {
		if len(cursors) != 1 {
			writeXRPCFailure(w, invalidRequest("cursor must appear once"))
			return
		}
		if afterDID, err = decodeDIDCursor("1", "getLabelers", cursors[0]); err != nil {
			writeXRPCFailure(w, err)
			return
		}
	}
	page, err := api.reader.ListLabelers(r.Context(), store.LabelerQuery{AfterDID: afterDID, Limit: limit})
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	response := struct {
		Cursor   string            `json:"cursor,omitempty"`
		Labelers []labelerResponse `json:"labelers"`
	}{Labelers: make([]labelerResponse, 0, len(page.Labelers))}
	for _, labeler := range page.Labelers {
		response.Labelers = append(response.Labelers, publicLabeler(labeler))
	}
	if page.NextDID != "" {
		response.Cursor = encodeDIDCursor("1", page.NextDID)
	}
	writeJSON(w, http.StatusOK, response)
}

func (api api) getEvents(w http.ResponseWriter, r *http.Request) {
	bySubject := r.PathValue("method") == GetSubjectEventsNSID
	var values url.Values
	var err error
	if bySubject {
		values, err = parseXRPCQuery(r.URL.RawQuery, "subject", "labeler", "reverse", "limit", "cursor")
	} else {
		values, err = parseXRPCQuery(r.URL.RawQuery, "labeler", "limit", "cursor")
	}
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	field := "labeler"
	if bySubject {
		field = "subject"
	}
	target := values.Get(field)
	if len(values[field]) != 1 || !(validDID(target) || (bySubject && validRecordURI(target))) {
		writeXRPCFailure(w, invalidRequest("invalid "+field))
		return
	}
	var labelerFilter []string
	var reverse bool
	if bySubject {
		if rawLabelers, ok := values["labeler"]; ok {
			seen := make(map[string]bool, len(rawLabelers))
			for _, l := range rawLabelers {
				if !validDID(l) {
					writeXRPCFailure(w, invalidRequest("labeler filter must contain valid DIDs"))
					return
				}
				if !seen[l] {
					seen[l] = true
					labelerFilter = append(labelerFilter, l)
				}
			}
			slices.Sort(labelerFilter)
		}
		reverse, err = parseOptionalBool(values, "reverse")
		if err != nil {
			writeXRPCFailure(w, err)
			return
		}
	}
	scope := target
	if bySubject {
		parts := append([]string{GetSubjectEventsNSID, target, strconv.FormatBool(reverse)}, labelerFilter...)
		scope = cursorScope(parts...)
	}
	limit, err := parseLimit(values)
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	beforeID := int64(0)
	if cursors, ok := values["cursor"]; ok {
		if len(cursors) != 1 {
			writeXRPCFailure(w, invalidRequest("cursor must appear once"))
			return
		}
		if beforeID, err = decodeEventsCursor(scope, cursors[0]); err != nil {
			writeXRPCFailure(w, err)
			return
		}
	}
	query := store.EventQuery{BeforeID: beforeID, Limit: limit, Reverse: reverse}
	if bySubject {
		query.Subject = target
		query.LabelerDIDs = labelerFilter
	} else {
		query.LabelerDID = target
	}
	page, err := api.reader.ListEvents(r.Context(), query)
	if err != nil {
		if errors.Is(err, store.ErrInvalidCursor) {
			writeXRPCError(w, http.StatusBadRequest, "InvalidCursor", "cursor does not match this query")
			return
		}
		writeXRPCFailure(w, err)
		return
	}
	if !bySubject && len(page.Events) == 0 && beforeID == 0 {
		if _, found, err := api.reader.GetLabeler(r.Context(), target); err != nil {
			writeXRPCFailure(w, err)
			return
		} else if !found {
			writeXRPCError(w, http.StatusNotFound, "LabelerNotFound", "no labeler with DID "+target)
			return
		}
	}
	response := struct {
		Cursor string          `json:"cursor,omitempty"`
		Events []eventResponse `json:"events"`
	}{Events: make([]eventResponse, 0, len(page.Events))}
	for _, event := range page.Events {
		response.Events = append(response.Events, publicEvent(event))
	}
	if page.NextBeforeID > 0 {
		response.Cursor = encodeEventsCursor(scope, page.NextBeforeID)
	}
	writeJSON(w, http.StatusOK, response)
}

func (api api) getOriginBackfill(w http.ResponseWriter, r *http.Request) {
	values, err := parseXRPCQuery(r.URL.RawQuery, "origin", "limit", "cursor")
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	if origins, ok := values["origin"]; ok && len(origins) > 0 {
		if len(origins) != 1 {
			writeXRPCFailure(w, invalidRequest("origin must appear once"))
			return
		}
		if _, hasLimit := values["limit"]; hasLimit {
			writeXRPCFailure(w, invalidRequest("origin cannot be combined with limit"))
			return
		}
		if _, hasCursor := values["cursor"]; hasCursor {
			writeXRPCFailure(w, invalidRequest("origin cannot be combined with cursor"))
			return
		}
		if !validDID(origins[0]) {
			writeXRPCFailure(w, invalidRequest("origin is not a valid DID"))
			return
		}
		origin, found, err := api.reader.GetOrigin(r.Context(), origins[0])
		if err != nil {
			writeXRPCFailure(w, err)
			return
		}
		if !found {
			writeXRPCError(w, http.StatusNotFound, "OriginNotFound", "no backfill origin with DID "+origins[0])
			return
		}
		writeJSON(w, http.StatusOK, struct {
			Origins []originResponse `json:"origins"`
		}{Origins: []originResponse{publicOrigin(origin)}})
		return
	}
	limit, err := parseLimit(values)
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	afterDID := ""
	if cursors, ok := values["cursor"]; ok {
		if len(cursors) != 1 {
			writeXRPCFailure(w, invalidRequest("cursor must appear once"))
			return
		}
		if afterDID, err = decodeDIDCursor("2", "getOriginBackfill", cursors[0]); err != nil {
			writeXRPCFailure(w, err)
			return
		}
	}
	page, err := api.reader.ListOrigins(r.Context(), store.OriginQuery{AfterDID: afterDID, Limit: limit})
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	response := struct {
		Cursor  string           `json:"cursor,omitempty"`
		Origins []originResponse `json:"origins"`
	}{Origins: make([]originResponse, 0, len(page.Origins))}
	for _, entry := range page.Origins {
		response.Origins = append(response.Origins, publicOrigin(entry))
	}
	if page.NextDID != "" {
		response.Cursor = encodeDIDCursor("2", page.NextDID)
	}
	writeJSON(w, http.StatusOK, response)
}

func parseXRPCQuery(rawQuery string, names ...string) (url.Values, error) {
	if len(rawQuery) > maxQueryBytes {
		return nil, invalidRequest("query is too long")
	}
	values, err := url.ParseQuery(rawQuery)
	if err != nil {
		return nil, invalidRequest("query is malformed")
	}
	for name := range values {
		if !slices.Contains(names, name) {
			return nil, invalidRequest("unknown parameter " + name)
		}
	}
	return values, nil
}

func parseLabelerParam(values url.Values) (string, error) {
	dids, ok := values["labeler"]
	if !ok || len(dids) != 1 {
		return "", invalidRequest("labeler is required exactly once")
	}
	if !validDID(dids[0]) {
		return "", invalidRequest("labeler is not a valid DID")
	}
	return dids[0], nil
}

func parseLimit(values url.Values) (int, error) {
	limits, ok := values["limit"]
	if !ok {
		return defaultLimit, nil
	}
	if len(limits) != 1 {
		return 0, invalidRequest("limit must appear once")
	}
	limit, err := strconv.ParseUint(limits[0], 10, 32)
	if err != nil || limit < 1 || limit > maxLimit {
		return 0, invalidRequest("limit must be between 1 and 200")
	}
	return int(limit), nil
}

func encodeDIDCursor(version, did string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(version + " " + did))
}

// decodeDIDCursor validates a DID-ordered page cursor bound to one method.
func decodeDIDCursor(version, method, cursor string) (string, error) {
	decoded, err := base64.RawURLEncoding.Strict().DecodeString(cursor)
	if err == nil {
		if did, matches := strings.CutPrefix(string(decoded), version+" "); matches && len(did) <= 2048 &&
			validDID(did) && encodeDIDCursor(version, did) == cursor {
			return did, nil
		}
	}
	return "", invalidCursor("cursor is not valid for " + method)
}

func encodeEventsCursor(did string, beforeID int64) string {
	return base64.RawURLEncoding.EncodeToString([]byte("1 " + did + " " + strconv.FormatInt(beforeID, 10)))
}

func decodeEventsCursor(did, cursor string) (int64, error) {
	decoded, err := base64.RawURLEncoding.Strict().DecodeString(cursor)
	if err == nil {
		if id, matches := strings.CutPrefix(string(decoded), "1 "+did+" "); matches {
			if beforeID, err := strconv.ParseInt(id, 10, 64); err == nil && beforeID > 0 &&
				encodeEventsCursor(did, beforeID) == cursor {
				return beforeID, nil
			}
		}
	}
	return 0, invalidCursor("cursor is not valid for this query")
}

type labelerResponse struct {
	DID             string     `json:"did"`
	Endpoint        string     `json:"endpoint,omitempty"`
	Source          string     `json:"source,omitempty"`
	Enabled         bool       `json:"enabled"`
	CreatedAt       *time.Time `json:"createdAt,omitempty"`
	UpdatedAt       *time.Time `json:"updatedAt,omitempty"`
	LastUpstreamSeq *int64     `json:"lastUpstreamSeq,omitempty"`
	Declarations    []string   `json:"declarations"`
}

func publicLabeler(labeler store.Labeler) labelerResponse {
	response := labelerResponse{
		DID:             labeler.DID,
		Endpoint:        labeler.Endpoint,
		Source:          labeler.Source,
		Enabled:         labeler.Enabled,
		LastUpstreamSeq: labeler.LastUpstreamSeq,
		Declarations:    append([]string{}, labeler.Declarations...),
	}
	if !labeler.CreatedAt.IsZero() {
		response.CreatedAt = &labeler.CreatedAt
	}
	if !labeler.UpdatedAt.IsZero() {
		response.UpdatedAt = &labeler.UpdatedAt
	}
	return response
}

type eventResponse struct {
	ID               int64            `json:"id"`
	Sequence         int64            `json:"sequence,omitempty"`
	UpstreamSequence int64            `json:"upstreamSequence"`
	BatchPosition    int              `json:"batchPosition"`
	LabelerDID       string           `json:"labelerDid"`
	SubjectURI       string           `json:"subjectUri"`
	SubjectCID       string           `json:"subjectCid,omitempty"`
	Value            string           `json:"value"`
	Negated          bool             `json:"negated"`
	CreatedAt        time.Time        `json:"createdAt"`
	ReceivedAt       time.Time        `json:"receivedAt"`
	ExpiresAt        *time.Time       `json:"expiresAt,omitempty"`
	Signature        lexutil.LexBytes `json:"signature,omitempty"`
	RawLabel         lexutil.LexBytes `json:"rawLabel,omitempty"`
}

func publicEvent(event store.Event) eventResponse {
	return eventResponse{
		ID: event.ID, Sequence: event.Sequence, UpstreamSequence: event.UpstreamSequence,
		BatchPosition: event.BatchPosition, LabelerDID: event.LabelerDID,
		SubjectURI: event.SubjectURI, SubjectCID: event.SubjectCID, Value: event.Value,
		Negated: event.Negated, CreatedAt: event.CreatedAt, ReceivedAt: event.ReceivedAt,
		ExpiresAt: event.ExpiresAt, Signature: event.Signature, RawLabel: event.RawCBOR,
	}
}

type originResponse struct {
	DID              string     `json:"did"`
	Status           string     `json:"status"`
	Endpoint         string     `json:"endpoint,omitempty"`
	EndpointSource   string     `json:"endpointSource,omitempty"`
	DiscoverySource  string     `json:"discoverySource,omitempty"`
	DiscoveredAt     *time.Time `json:"discoveredAt,omitempty"`
	Cursor           int64      `json:"cursor"`
	LatestSeq        *int64     `json:"latestSeq,omitempty"`
	EarliestSeq      *int64     `json:"earliestSeq,omitempty"`
	KnownUpstreamSeq *int64     `json:"knownUpstreamSeq,omitempty"`
	HistoryBasis     string     `json:"historyBasis"`
	LabelsApplied    int64      `json:"labelsApplied"`
	LabelsDuplicated int64      `json:"labelsDuplicated"`
	RejectedMessages int64      `json:"rejectedMessages"`
	LastEventAt      *time.Time `json:"lastEventAt,omitempty"`
	LastAttemptAt    *time.Time `json:"lastAttemptAt,omitempty"`
	Attempts         int64      `json:"attempts"`
	LastError        string     `json:"lastError,omitempty"`
}

func publicOrigin(origin store.Origin) originResponse {
	response := originResponse{
		DID:              origin.DID,
		Status:           origin.Status,
		Endpoint:         origin.Endpoint,
		EndpointSource:   origin.EndpointSource,
		DiscoverySource:  origin.DiscoverySource,
		Cursor:           origin.Cursor,
		LatestSeq:        origin.LatestSeq,
		EarliestSeq:      origin.EarliestSeq,
		KnownUpstreamSeq: origin.KnownUpstreamSeq,
		HistoryBasis:     historyBasis(origin),
		LabelsApplied:    origin.LabelsApplied,
		LabelsDuplicated: origin.LabelsDuplicated,
		RejectedMessages: origin.RejectedMessages,
		Attempts:         origin.Attempts,
		LastError:        origin.LastError,
	}
	if !origin.DiscoveredAt.IsZero() {
		response.DiscoveredAt = &origin.DiscoveredAt
	}
	if !origin.LastEventAt.IsZero() {
		response.LastEventAt = &origin.LastEventAt
	}
	if !origin.LastAttemptAt.IsZero() {
		response.LastAttemptAt = &origin.LastAttemptAt
	}
	return response
}

// historyBasis reports, honestly, how much of an origin's history is
// represented: only that the origin's own stream reached us from its
// beginning — completeness before the first observed sequence cannot be
// proven from outside.
func historyBasis(origin store.Origin) string {
	if origin.EarliestSeq == nil {
		return store.OriginHistoryUnknown
	}
	if *origin.EarliestSeq <= 1 {
		return store.OriginHistoryStart
	}
	return store.OriginHistoryRetained
}

type gapResponse struct {
	FromSequence int64     `json:"fromSequence"`
	ToSequence   int64     `json:"toSequence"`
	Reason       string    `json:"reason"`
	DetectedAt   time.Time `json:"detectedAt"`
}

func (api api) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), queryTimeout)
	defer cancel()
	state, err := api.reader.State(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "storage_unavailable")
		return
	}

	response := struct {
		Status          string       `json:"status"`
		Cursor          int64        `json:"cursor"`
		LastFrameAt     *time.Time   `json:"lastFrameAt,omitempty"`
		GapCount        int64        `json:"gapCount"`
		QuarantineCount int64        `json:"quarantineCount"`
		LastGap         *gapResponse `json:"lastGap,omitempty"`
	}{Status: "ok", Cursor: state.Cursor, GapCount: state.GapCount, QuarantineCount: state.QuarantineCount}
	if !state.LastFrameAt.IsZero() {
		response.LastFrameAt = &state.LastFrameAt
	}
	if gap := state.LastGap; gap != nil {
		response.LastGap = &gapResponse{
			FromSequence: gap.FromSequence, ToSequence: gap.ToSequence,
			Reason: gap.Reason, DetectedAt: gap.DetectedAt,
		}
	}
	writeJSON(w, http.StatusOK, response)
}

func writeError(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, struct {
		Error string `json:"error"`
	}{Error: code})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	encoded, err := json.Marshal(value)
	if err != nil {
		status = http.StatusInternalServerError
		encoded = []byte(`{"error":"encoding_failed"}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(append(encoded, '\n'))
}
