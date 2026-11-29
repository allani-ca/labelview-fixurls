package httpapi

import (
	"context"
	"embed"
	"io/fs"
	"net/http"
	"path"
	"strings"
	"time"

	"labelview/internal/store"
)

//go:embed ui
var embeddedUI embed.FS

type statsResponse struct {
	Status                 string           `json:"status"`
	DatabaseBytes          int64            `json:"databaseBytes"`
	Relay                  relayStatsResp   `json:"relay"`
	RegisteredLabelers     int64            `json:"registeredLabelers"`
	EnabledLabelers        int64            `json:"enabledLabelers"`
	TotalAppliedEvents     int64            `json:"totalAppliedEvents"`
	TotalNegatedEvents     int64            `json:"totalNegatedEvents"`
	TotalLabelerValues     int64            `json:"totalLabelerValues"`
	UniqueValueNames       int64            `json:"uniqueValueNames"`
	OriginLabelsApplied    int64            `json:"originLabelsApplied"`
	OriginLabelsDuplicated int64            `json:"originLabelsDuplicated"`
	OriginRejectedMessages int64            `json:"originRejectedMessages"`
	OriginsByStatus        map[string]int64 `json:"originsByStatus"`
	OriginsByHistoryBasis  map[string]int64 `json:"originsByHistoryBasis"`
	ActiveOrigins          []originResponse `json:"activeOrigins"`
	TopLabelers            []labelerStatRes `json:"topLabelers"`
	TopValues              []valueStatRes   `json:"topValues"`
}

type relayStatsResp struct {
	Cursor          int64        `json:"cursor"`
	LastFrameAt     *time.Time   `json:"lastFrameAt,omitempty"`
	GapCount        int64        `json:"gapCount"`
	QuarantineCount int64        `json:"quarantineCount"`
	LastGap         *gapResponse `json:"lastGap,omitempty"`
}

type labelerStatRes struct {
	DID              string `json:"did"`
	Endpoint         string `json:"endpoint,omitempty"`
	Status           string `json:"status,omitempty"`
	HistoryBasis     string `json:"historyBasis"`
	AppliedCount     int64  `json:"appliedCount"`
	NegatedCount     int64  `json:"negatedCount"`
	ValueCount       int64  `json:"valueCount"`
	LatestActivityAt string `json:"latestActivityAt"`
}

type valueStatRes struct {
	Value        string `json:"value"`
	AppliedCount int64  `json:"appliedCount"`
	NegatedCount int64  `json:"negatedCount"`
	LabelerCount int64  `json:"labelerCount"`
}

func (api api) stats(w http.ResponseWriter, r *http.Request) {
	resp, completed := api.coalescer.do(r.Context(), "__stats__", func() bufferedResponse {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), queryTimeout)
		defer cancel()
		buf := newResponseBuffer()
		api.writeStats(buf, ctx)
		return buf.finish()
	})
	if !completed {
		return
	}
	for k, vals := range resp.header {
		if strings.EqualFold(k, "Cache-Control") || strings.EqualFold(k, "Access-Control-Allow-Origin") {
			continue
		}
		w.Header()[k] = append([]string(nil), vals...)
	}
	if resp.status == http.StatusOK {
		w.Header().Set("Cache-Control", cacheControlLive)
	} else {
		w.Header().Set("Cache-Control", "no-store")
	}
	w.WriteHeader(resp.status)
	if r.Method != http.MethodHead && len(resp.body) > 0 {
		_, _ = w.Write(resp.body)
	}
}

func (api api) writeStats(w http.ResponseWriter, ctx context.Context) {
	s, err := api.reader.Stats(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "storage_unavailable")
		return
	}
	out := statsResponse{
		Status:        "ok",
		DatabaseBytes: s.DatabaseBytes,
		Relay: relayStatsResp{
			Cursor:          s.Relay.Cursor,
			GapCount:        s.Relay.GapCount,
			QuarantineCount: s.Relay.QuarantineCount,
		},
		RegisteredLabelers:     s.RegisteredLabelers,
		EnabledLabelers:        s.EnabledLabelers,
		TotalAppliedEvents:     s.TotalAppliedEvents,
		TotalNegatedEvents:     s.TotalNegatedEvents,
		TotalLabelerValues:     s.TotalLabelerValues,
		UniqueValueNames:       s.UniqueValueNames,
		OriginLabelsApplied:    s.OriginLabelsApplied,
		OriginLabelsDuplicated: s.OriginLabelsDuplicated,
		OriginRejectedMessages: s.OriginRejectedMessages,
		OriginsByStatus:        s.OriginsByStatus,
		OriginsByHistoryBasis:  s.OriginsByHistoryBasis,
		ActiveOrigins:          make([]originResponse, 0, len(s.ActiveOrigins)),
		TopLabelers:            make([]labelerStatRes, 0, len(s.TopLabelers)),
		TopValues:              make([]valueStatRes, 0, len(s.TopValues)),
	}
	if !s.Relay.LastFrameAt.IsZero() {
		t := s.Relay.LastFrameAt
		out.Relay.LastFrameAt = &t
	}
	if gap := s.Relay.LastGap; gap != nil {
		out.Relay.LastGap = &gapResponse{
			FromSequence: gap.FromSequence,
			ToSequence:   gap.ToSequence,
			Reason:       gap.Reason,
			DetectedAt:   gap.DetectedAt,
		}
	}
	for _, o := range s.ActiveOrigins {
		out.ActiveOrigins = append(out.ActiveOrigins, publicOrigin(o))
	}
	for _, l := range s.TopLabelers {
		out.TopLabelers = append(out.TopLabelers, labelerStatRes{
			DID:              l.DID,
			Endpoint:         l.Endpoint,
			Status:           l.Status,
			HistoryBasis:     l.HistoryBasis,
			AppliedCount:     l.AppliedCount,
			NegatedCount:     l.NegatedCount,
			ValueCount:       l.ValueCount,
			LatestActivityAt: l.LatestActivityAt.UTC().Format(time.RFC3339Nano),
		})
	}
	for _, v := range s.TopValues {
		out.TopValues = append(out.TopValues, valueStatRes{
			Value:        v.Value,
			AppliedCount: v.AppliedCount,
			NegatedCount: v.NegatedCount,
			LabelerCount: v.LabelerCount,
		})
	}
	writeJSON(w, http.StatusOK, out)
}

func uiHandler() http.Handler {
	sub, err := fs.Sub(embeddedUI, "ui")
	if err != nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeError(w, http.StatusNotFound, "not_found")
		})
	}
	fileServer := http.FileServer(http.FS(sub))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD, OPTIONS")
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed")
			return
		}
		clean := path.Clean(r.URL.Path)
		if clean == "/" {
			data, err := fs.ReadFile(sub, "index.html")
			if err != nil {
				writeError(w, http.StatusNotFound, "not_found")
				return
			}
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Header().Set("Cache-Control", "public, max-age=60, s-maxage=300")
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				_, _ = w.Write(data)
			}
			return
		}
		// Serve only real embedded static assets (e.g. /assets/*); unknown paths return JSON 404.
		rel := strings.TrimPrefix(clean, "/")
		info, err := fs.Stat(sub, rel)
		if err != nil || info.IsDir() {
			writeError(w, http.StatusNotFound, "not_found")
			return
		}
		if strings.HasPrefix(rel, "assets/") {
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		} else {
			w.Header().Set("Cache-Control", "public, max-age=300, s-maxage=600")
		}
		fileServer.ServeHTTP(w, r)
	})
}

var _ = store.Stats{}
