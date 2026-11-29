package httpapi

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"labelview/internal/store"
)

type accountCursor struct {
	Scope string `json:"s"`
	store.AccountPosition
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
