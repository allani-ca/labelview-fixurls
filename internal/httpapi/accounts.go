package httpapi

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"time"

	"labelview/internal/store"
)

type accountCursor struct {
	Scope string `json:"s"`
	store.AccountPosition
}

type targetCursor struct {
	Scope string `json:"s"`
	store.TargetPosition
}

type targetResponse struct {
	Subject          string `json:"subject"`
	SubjectCID       string `json:"subjectCid,omitempty"`
	LatestActivityAt string `json:"latestActivityAt"`
}

type labelerValueCursor struct {
	Scope string `json:"s"`
	store.LabelerValuePosition
}

type labelerValueResponse struct {
	Value            string `json:"value"`
	AppliedCount     int64  `json:"appliedCount"`
	NegatedCount     int64  `json:"negatedCount"`
	FirstSeenAt      string `json:"firstSeenAt"`
	LatestActivityAt string `json:"latestActivityAt"`
}

type accountResponse struct {
	DID              string `json:"did"`
	LatestActivityAt string `json:"latestActivityAt"`
	Status           string `json:"status"`
	ExpiresAt        string `json:"expiresAt,omitempty"`
}

func (api api) getLabeledAccounts(w http.ResponseWriter, r *http.Request) {
	values, err := parseXRPCQuery(r.URL.RawQuery, "labeler", "value", "activeOnly", "reverse", "limit", "cursor")
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	labeler, err := parseLabelerParam(values)
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	rawValues := values["value"]
	if len(rawValues) != 1 || rawValues[0] == "" {
		writeXRPCFailure(w, invalidRequest("value must be a non-empty string"))
		return
	}
	labelValue := rawValues[0]

	activeOnly, err := parseOptionalBool(values, "activeOnly")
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
		GetLabeledAccountsNSID, labeler, labelValue,
		strconv.FormatBool(activeOnly), strconv.FormatBool(reverse),
	)
	var before accountCursor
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

	accounts, next, err := api.reader.ListLabeledAccounts(r.Context(), store.AccountQuery{
		LabelerDID: labeler,
		Value:      labelValue,
		ActiveOnly: activeOnly,
		Reverse:    reverse,
		Before:     before.AccountPosition,
		Limit:      limit,
	})
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}

	response := struct {
		Cursor   string            `json:"cursor,omitempty"`
		Accounts []accountResponse `json:"accounts"`
	}{Accounts: make([]accountResponse, 0, len(accounts))}
	for _, a := range accounts {
		item := accountResponse{
			DID:              a.DID,
			LatestActivityAt: a.LatestActivityAt.UTC().Format(time.RFC3339Nano),
			Status:           a.Status,
		}
		if a.ExpiresAt != nil {
			item.ExpiresAt = a.ExpiresAt.UTC().Format(time.RFC3339Nano)
		}
		response.Accounts = append(response.Accounts, item)
	}
	if next != nil {
		raw, _ := json.Marshal(accountCursor{Scope: scope, AccountPosition: *next})
		response.Cursor = base64.RawURLEncoding.EncodeToString(raw)
	}
	writeJSON(w, http.StatusOK, response)
}

func (api api) getLabelTargets(w http.ResponseWriter, r *http.Request) {
	values, err := parseXRPCQuery(r.URL.RawQuery, "labeler", "value", "type", "collection", "limit", "cursor")
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	labeler, err := parseLabelerParam(values)
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	rawValues := values["value"]
	if len(rawValues) != 1 || rawValues[0] == "" {
		writeXRPCFailure(w, invalidRequest("value must be a non-empty string"))
		return
	}
	labelValue := rawValues[0]

	var hasTypeAccount, hasTypeRecord bool
	if rawTypes, ok := values["type"]; ok {
		for _, typ := range rawTypes {
			switch typ {
			case "account":
				hasTypeAccount = true
			case "record":
				hasTypeRecord = true
			default:
				writeXRPCFailure(w, invalidRequest("type must be 'account' or 'record'"))
				return
			}
		}
	}

	var collections []string
	if rawCols, ok := values["collection"]; ok {
		seen := make(map[string]bool, len(rawCols))
		for _, col := range rawCols {
			if !validNSID(col) {
				writeXRPCFailure(w, invalidRequest("collection must contain valid NSIDs"))
				return
			}
			if !seen[col] {
				seen[col] = true
				collections = append(collections, col)
			}
		}
		slices.Sort(collections)
	}

	includeAccounts := !hasTypeAccount && !hasTypeRecord && len(collections) == 0
	includeRecords := includeAccounts
	if hasTypeAccount || hasTypeRecord || len(collections) > 0 {
		includeAccounts = hasTypeAccount
		includeRecords = hasTypeRecord || len(collections) > 0
	}

	limit, err := parseLimit(values)
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}

	scopeParts := append([]string{
		GetLabelTargetsNSID, labeler, labelValue,
		strconv.FormatBool(includeAccounts), strconv.FormatBool(includeRecords),
	}, collections...)
	scope := cursorScope(scopeParts...)

	var before targetCursor
	if cursors, ok := values["cursor"]; ok {
		if len(cursors) != 1 {
			writeXRPCFailure(w, invalidRequest("cursor must appear once"))
			return
		}
		raw, err := base64.RawURLEncoding.Strict().DecodeString(cursors[0])
		if err != nil || json.Unmarshal(raw, &before) != nil || before.Scope != scope || before.ID <= 0 ||
			(before.Kind != store.TargetKindRecord && before.Kind != store.TargetKindAccount) {
			writeXRPCFailure(w, invalidCursor("cursor is not valid for this query"))
			return
		}
	}

	targets, next, err := api.reader.ListActiveTargets(r.Context(), store.TargetQuery{
		LabelerDID:      labeler,
		Value:           labelValue,
		IncludeAccounts: includeAccounts,
		IncludeRecords:  includeRecords,
		Collections:     collections,
		Before:          before.TargetPosition,
		Limit:           limit,
	})
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}

	response := struct {
		Cursor  string           `json:"cursor,omitempty"`
		Targets []targetResponse `json:"targets"`
	}{Targets: make([]targetResponse, 0, len(targets))}
	for _, t := range targets {
		response.Targets = append(response.Targets, targetResponse{
			Subject:          t.Subject,
			SubjectCID:       t.SubjectCID,
			LatestActivityAt: t.LatestActivityAt.UTC().Format(time.RFC3339Nano),
		})
	}
	if next != nil {
		raw, _ := json.Marshal(targetCursor{Scope: scope, TargetPosition: *next})
		response.Cursor = base64.RawURLEncoding.EncodeToString(raw)
	}
	writeJSON(w, http.StatusOK, response)
}

func (api api) getLabelerValues(w http.ResponseWriter, r *http.Request) {
	values, err := parseXRPCQuery(r.URL.RawQuery, "labeler", "limit", "cursor")
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	labeler, err := parseLabelerParam(values)
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}
	limit, err := parseLimit(values)
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}

	scope := cursorScope(GetLabelerValuesNSID, labeler)
	var before labelerValueCursor
	if cursors, ok := values["cursor"]; ok {
		if len(cursors) != 1 {
			writeXRPCFailure(w, invalidRequest("cursor must appear once"))
			return
		}
		raw, err := base64.RawURLEncoding.Strict().DecodeString(cursors[0])
		if err != nil || json.Unmarshal(raw, &before) != nil || before.Scope != scope || before.Value == "" {
			writeXRPCFailure(w, invalidCursor("cursor is not valid for this query"))
			return
		}
	}

	items, next, err := api.reader.ListLabelerValues(r.Context(), store.LabelerValueQuery{
		LabelerDID: labeler,
		Before:     before.LabelerValuePosition,
		Limit:      limit,
	})
	if err != nil {
		writeXRPCFailure(w, err)
		return
	}

	response := struct {
		Cursor string                 `json:"cursor,omitempty"`
		Values []labelerValueResponse `json:"values"`
	}{Values: make([]labelerValueResponse, 0, len(items))}
	for _, item := range items {
		response.Values = append(response.Values, labelerValueResponse{
			Value:            item.Value,
			AppliedCount:     item.AppliedCount,
			NegatedCount:     item.NegatedCount,
			FirstSeenAt:      item.FirstSeenAt.UTC().Format(time.RFC3339Nano),
			LatestActivityAt: item.LatestActivityAt.UTC().Format(time.RFC3339Nano),
		})
	}
	if next != nil {
		raw, _ := json.Marshal(labelerValueCursor{Scope: scope, LabelerValuePosition: *next})
		response.Cursor = base64.RawURLEncoding.EncodeToString(raw)
	}
	writeJSON(w, http.StatusOK, response)
}
