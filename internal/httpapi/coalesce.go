package httpapi

import (
	"bytes"
	"context"
	"maps"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	// queryTimeout bounds each SQLite read served over HTTP so slow queries
	// cannot pin reader pool connections indefinitely.
	queryTimeout = 10 * time.Second

	// cacheControlLive lets CDN edges and browsers absorb bursts on active
	// listings while staying fresh within seconds.
	cacheControlLive = "public, max-age=15, s-maxage=30, stale-while-revalidate=60"

	// cacheControlPaged caches stable cursor-paginated historical event pages
	// longer at the edge.
	cacheControlPaged = "public, max-age=60, s-maxage=300, stale-while-revalidate=600"
)

type bufferedResponse struct {
	status int
	header http.Header
	body   []byte
}

type responseBuffer struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func newResponseBuffer() *responseBuffer {
	return &responseBuffer{header: make(http.Header)}
}

func (b *responseBuffer) Header() http.Header { return b.header }

func (b *responseBuffer) WriteHeader(code int) {
	if b.status == 0 {
		b.status = code
	}
}

func (b *responseBuffer) Write(p []byte) (int, error) {
	if b.status == 0 {
		b.status = http.StatusOK
	}
	return b.body.Write(p)
}

func (b *responseBuffer) finish() bufferedResponse {
	status := b.status
	if status == 0 {
		status = http.StatusOK
	}
	return bufferedResponse{
		status: status,
		header: b.header.Clone(),
		body:   bytes.Clone(b.body.Bytes()),
	}
}

type flightCall struct {
	done chan struct{}
	resp bufferedResponse
}

// responseCoalescer deduplicates simultaneous identical GET/HEAD XRPC requests
// so traffic spikes on one hot subject or label execute a single SQLite read.
type responseCoalescer struct {
	mu       sync.Mutex
	inFlight map[string]*flightCall
}

func newResponseCoalescer() *responseCoalescer {
	return &responseCoalescer{inFlight: make(map[string]*flightCall)}
}

func (c *responseCoalescer) do(ctx context.Context, key string, fn func() bufferedResponse) (bufferedResponse, bool) {
	if ctx.Err() != nil {
		return bufferedResponse{}, false
	}
	c.mu.Lock()
	if call, ok := c.inFlight[key]; ok {
		c.mu.Unlock()
		select {
		case <-call.done:
			return call.resp, true
		case <-ctx.Done():
			return bufferedResponse{}, false
		}
	}
	call := &flightCall{done: make(chan struct{})}
	c.inFlight[key] = call
	c.mu.Unlock()

	go func() {
		defer func() {
			c.mu.Lock()
			delete(c.inFlight, key)
			c.mu.Unlock()
			close(call.done)
		}()
		call.resp = fn()
	}()

	select {
	case <-call.done:
		return call.resp, true
	case <-ctx.Done():
		return bufferedResponse{}, false
	}
}

func canonicalFlightKey(method, rawQuery string) (string, bool) {
	if len(rawQuery) > maxQueryBytes || strings.Contains(rawQuery, ";") {
		return "", false
	}
	values, err := url.ParseQuery(rawQuery)
	if err != nil {
		return "", false
	}
	return method + "?" + values.Encode(), true
}

func xrpcCacheControl(method, rawQuery string, status int) string {
	if status != http.StatusOK {
		return "no-store"
	}
	if method == GetLabelerEventsNSID || method == GetSubjectEventsNSID {
		if values, err := url.ParseQuery(rawQuery); err == nil && values.Get("cursor") != "" {
			return cacheControlPaged
		}
	}
	return cacheControlLive
}

func writeBuffered(w http.ResponseWriter, method string, r *http.Request, resp bufferedResponse) {
	for k, vals := range resp.header {
		if strings.EqualFold(k, "Cache-Control") || strings.EqualFold(k, "Access-Control-Allow-Origin") {
			continue
		}
		w.Header()[k] = append([]string(nil), vals...)
	}
	w.Header().Set("Cache-Control", xrpcCacheControl(method, r.URL.RawQuery, resp.status))
	w.WriteHeader(resp.status)
	if r.Method != http.MethodHead && len(resp.body) > 0 {
		_, _ = w.Write(resp.body)
	}
}

// cloneRequestForFlight detaches the request context from the first caller's
// disconnect while preserving values and applying queryTimeout.
func cloneRequestForFlight(r *http.Request) (*http.Request, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), queryTimeout)
	cloned := r.Clone(ctx)
	cloned.Method = http.MethodGet
	if r.Header != nil {
		cloned.Header = make(http.Header, len(r.Header))
		maps.Copy(cloned.Header, r.Header)
	}
	return cloned, cancel
}
