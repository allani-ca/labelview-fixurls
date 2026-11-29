package origin

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/fxamacker/cbor/v2"

	"labelview/internal/store"
)

const (
	originADID  = "did:plc:originA"
	quietDID    = "did:plc:quietorigin"
	brokenDID   = "did:plc:brokenorigin"
	hintedDID   = "did:plc:hintedorigin"
	defendedDID = "did:plc:ssrftest"
)

// fakeLabeler is one scripted origin: it serves subscribeLabels frames from
// its message log, skipping sequences at or below the requested cursor.
type fakeLabeler struct {
	t *testing.T

	mu       sync.Mutex
	messages []map[string]any
	served   map[int64]bool
}

func (fake *fakeLabeler) add(seq int64, labels ...map[string]any) {
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if fake.served == nil {
		fake.served = map[int64]bool{}
	}
	fake.messages = append(fake.messages, map[string]any{
		"op": 1, "t": "#labels", "seq": seq, "labels": labels,
	})
}

func (fake *fakeLabeler) handler(writer http.ResponseWriter, request *http.Request) {
	if request.URL.Path != subscribePath {
		http.NotFound(writer, request)
		return
	}
	cursor, _ := strconv.ParseInt(request.URL.Query().Get("cursor"), 10, 64)
	fake.mu.Lock()
	pending := make([]map[string]any, 0, len(fake.messages))
	for _, message := range fake.messages {
		if message["seq"].(int64) > cursor && !fake.served[message["seq"].(int64)] {
			pending = append(pending, message)
		}
	}
	fake.mu.Unlock()
	if cursor == 0 {
		// A full replay from the start always resends everything, as an
		// origin retaining history would.
		fake.mu.Lock()
		pending = append([]map[string]any{}, fake.messages...)
		fake.mu.Unlock()
	}
	connection, err := websocket.Accept(writer, request, nil)
	if err != nil {
		fake.t.Errorf("accept origin websocket: %v", err)
		return
	}
	defer connection.CloseNow()
	ctx, cancel := context.WithTimeout(request.Context(), 30*time.Second)
	defer cancel()
	// The standard atproto stream framing: a header object followed by the
	// message body in the same WebSocket message.
	for _, message := range pending {
		body := map[string]any{"seq": message["seq"], "labels": message["labels"]}
		encoded, err := cbor.Marshal(map[string]any{"op": 1, "t": "#labels"})
		if err != nil {
			fake.t.Errorf("marshal origin header: %v", err)
			return
		}
		encodedBody, err := cbor.Marshal(body)
		if err != nil {
			fake.t.Errorf("marshal origin message: %v", err)
			return
		}
		if err := connection.Write(ctx, websocket.MessageBinary, append(encoded, encodedBody...)); err != nil {
			return
		}
		fake.mu.Lock()
		fake.served[message["seq"].(int64)] = true
		fake.mu.Unlock()
	}
	// Park quietly; the engine releases the worker after its idle timeout.
	for {
		if _, _, err := connection.Read(ctx); err != nil {
			return
		}
	}
}

// fakeResolver serves DID documents for did:plc identifiers.
type fakeResolver struct {
	documents map[string]map[string]any
}

func (resolver *fakeResolver) handler(writer http.ResponseWriter, request *http.Request) {
	document, ok := resolver.documents[strings.TrimPrefix(request.URL.Path, "/")]
	if !ok {
		http.NotFound(writer, request)
		return
	}
	encoded, err := json.Marshal(document)
	if err != nil {
		http.Error(writer, err.Error(), http.StatusInternalServerError)
		return
	}
	_, _ = writer.Write(encoded)
}

func labelerDocument(endpoint string) map[string]any {
	return map[string]any{
		"service": []map[string]any{{
			"id": "#atproto_labeler", "type": atProtoLabelerType, "serviceEndpoint": endpoint,
		}},
	}
}

func newEngine(t *testing.T, db *store.Store, resolverURL string, allowPrivate bool, workers int) (context.CancelFunc, chan error) {
	t.Helper()
	engine, err := New(Config{
		Workers:         workers,
		IdleTimeout:     300 * time.Millisecond,
		RevisitInterval: 500 * time.Millisecond,
		BackoffBase:     100 * time.Millisecond,
		BackoffMax:      time.Second,
		DIDResolver:     resolverURL,
		AllowPrivate:    allowPrivate,
		Logger:          quietLogger(),
	}, db)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- engine.Run(ctx) }()
	return cancel, done
}

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func waitFor(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// TestBackfillIngestsOverlapNegationsAndRestarts drives the engine against
// several scripted origins: full-history replay with relay overlap, an older
// negation, a malformed message, a registry-hint endpoint, an unreachable
// origin, a quiet origin, and resumption across a restart.
func TestBackfillIngestsOverlapNegationsAndRestarts(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	labelerA := &fakeLabeler{t: t}
	labelerQuiet := &fakeLabeler{t: t}
	labelerHinted := &fakeLabeler{t: t}
	serverA := httptest.NewServer(http.HandlerFunc(labelerA.handler))
	serverQuiet := httptest.NewServer(http.HandlerFunc(labelerQuiet.handler))
	serverHinted := httptest.NewServer(http.HandlerFunc(labelerHinted.handler))
	t.Cleanup(func() {
		serverA.Close()
		serverQuiet.Close()
		serverHinted.Close()
	})

	resolver := &fakeResolver{documents: map[string]map[string]any{
		originADID: labelerDocument(serverA.URL),
		quietDID:   labelerDocument(serverQuiet.URL),
		// No entry for hintedDID: resolution fails and the registry hint is
		// used instead.
		brokenDID: labelerDocument("http://127.0.0.1:1"),
	}}
	resolverServer := httptest.NewServer(http.HandlerFunc(resolver.handler))
	t.Cleanup(func() { resolverServer.Close() })

	// A label the relay already mirrored: the origin's historical replay
	// carries the same canonical content (signed, different position and
	// upstream sequence) and must deduplicate against it.
	overlapTime, err := time.Parse(time.RFC3339, "2025-12-31T00:00:00Z")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.ApplyFrame(ctx, store.Frame{Sequence: 700, ReceivedAt: overlapTime, Events: []store.Event{{
		Sequence: 700, UpstreamSequence: 99, BatchPosition: 4, LabelerDID: originADID,
		SubjectURI: "at://did:plc:subject/app.bsky.feed.post/overlap", SubjectCID: "bafyoverlap",
		Value: "spam", CreatedAt: overlapTime,
	}}}); err != nil {
		t.Fatal(err)
	}

	labelerA.add(1,
		map[string]any{
			"src": originADID, "uri": "at://did:plc:subject/app.bsky.feed.post/overlap",
			"cid": "bafyoverlap", "val": "spam", "cts": "2025-12-31T00:00:00Z",
			"sig": []byte{7, 7},
		},
		map[string]any{
			"src": originADID, "uri": "did:plc:one", "val": "fresh",
			"cts": "2026-01-02T00:00:00.1234567891Z",
		},
	)
	// A negation whose creation timestamp is older than the label above.
	labelerA.add(2, map[string]any{
		"src": originADID, "uri": "did:plc:one", "val": "fresh", "neg": true,
		"cts": "2026-01-01T00:00:00Z",
	})
	// A deterministically malformed message: the label's src is not the
	// origin DID.
	labelerA.add(3, map[string]any{
		"src": "did:plc:someone-else", "uri": "did:plc:bad", "val": "forged",
		"cts": "2026-01-02T12:00:00Z",
	})
	labelerA.add(4, map[string]any{
		"src": originADID, "uri": "did:plc:two", "val": "fresh2",
		"cts": "2026-01-03T00:00:00Z",
	})
	labelerHinted.add(1, map[string]any{
		"src": hintedDID, "uri": "did:plc:hinted-subject", "val": "hint",
		"cts": "2026-02-01T00:00:00Z",
	})

	if err := db.UpsertOrigins(ctx, []store.Origin{
		{DID: originADID},
		{DID: brokenDID},
		{DID: quietDID},
		// The registry hint: used because the DID document cannot be
		// resolved for this origin.
		{DID: hintedDID, Endpoint: serverHinted.URL},
	}); err != nil {
		t.Fatal(err)
	}

	cancel, done := newEngine(t, db, resolverServer.URL, true, 2)

	// Full-history replay from cursor 0: overlap deduplicated, negation and
	// fresh labels applied, malformed message rejected.
	waitFor(t, "originA to replay its history", func() bool {
		origin, _, err := db.GetOrigin(ctx, originADID)
		return err == nil && origin.Cursor == 4
	})
	waitFor(t, "originA's verified endpoint to be recorded", func() bool {
		origin, _, err := db.GetOrigin(ctx, originADID)
		return err == nil && origin.Endpoint == serverA.URL && origin.EndpointSource == "didDocument"
	})
	origin, _, err := db.GetOrigin(ctx, originADID)
	if err != nil {
		t.Fatal(err)
	}
	if origin.LabelsApplied != 3 || origin.LabelsDuplicated != 1 || origin.RejectedMessages != 1 ||
		origin.EarliestSeq == nil || *origin.EarliestSeq != 1 || origin.LatestSeq == nil || *origin.LatestSeq != 4 {
		t.Fatalf("originA coverage = %+v", origin)
	}
	if origin.EndpointSource != "didDocument" || origin.Endpoint != serverA.URL {
		t.Fatalf("originA endpoint = %q (%q)", origin.Endpoint, origin.EndpointSource)
	}
	page, err := db.ListEvents(ctx, store.EventQuery{LabelerDID: originADID, Limit: 10})
	if err != nil || len(page.Events) != 4 {
		t.Fatalf("originA events = %+v, %v", page, err)
	}
	values := make([]string, 0, len(page.Events))
	for _, event := range page.Events {
		values = append(values, event.Value)
	}
	if want := []string{"fresh2", "fresh", "fresh", "spam"}; !reflect.DeepEqual(values, want) {
		t.Fatalf("originA order = %v, want %v", values, want)
	}
	if !page.Events[2].Negated || page.Events[3].Negated {
		t.Fatalf("negation flags = %+v", page.Events[2:])
	}
	// The backfilled rows carry no relay sequence; the relay's own row for
	// the overlap keeps its provenance.
	for _, event := range page.Events[:3] {
		if event.Sequence != 0 {
			t.Fatalf("backfilled row carries a synthesized relay sequence: %+v", event)
		}
	}
	if page.Events[3].Sequence != 700 || page.Events[3].UpstreamSequence != 99 {
		t.Fatalf("relay overlap row changed: %+v", page.Events[3])
	}
	if page.Events[2].UpstreamSequence != 2 || page.Events[1].UpstreamSequence != 1 {
		t.Fatalf("backfilled upstream sequences wrong: %+v", page.Events[1:3])
	}
	// Raw label fidelity from the origin stream.
	if !bytes.Contains(page.Events[1].RawCBOR, []byte("1234567891")) {
		t.Fatalf("origin raw label lost fraction text: %x", page.Events[1].RawCBOR)
	}

	// The registry-hinted origin works without a resolvable DID document.
	waitFor(t, "hinted origin to be visited via the registry hint", func() bool {
		origin, _, err := db.GetOrigin(ctx, hintedDID)
		return err == nil && origin.Cursor == 1 && origin.EndpointSource == "registry"
	})

	// The unreachable origin is recorded as failing with backoff; the rest
	// of the network is unaffected.
	waitFor(t, "unreachable origin to back off", func() bool {
		origin, _, err := db.GetOrigin(ctx, brokenDID)
		return err == nil && origin.Status == store.OriginBackoff && origin.Attempts >= 1 &&
			origin.LastError != ""
	})

	// The quiet origin releases the worker without blocking others.
	waitFor(t, "quiet origin to release its worker", func() bool {
		origin, _, err := db.GetOrigin(ctx, quietDID)
		return err == nil && origin.Status == store.OriginQuiet && !origin.LastAttemptAt.IsZero()
	})

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("engine did not stop")
	}

	// Restart: the durable per-origin cursor resumes the stream where it
	// stopped; the origin only has later messages left.
	labelerA.add(5, map[string]any{
		"src": originADID, "uri": "did:plc:three", "val": "fresh3",
		"cts": "2026-01-04T00:00:00Z",
	})
	cancel, done = newEngine(t, db, resolverServer.URL, true, 2)
	waitFor(t, "restarted engine to resume from the durable cursor", func() bool {
		origin, _, err := db.GetOrigin(ctx, originADID)
		return err == nil && origin.Cursor == 5 && origin.LabelsApplied == 4
	})
	page, err = db.ListEvents(ctx, store.EventQuery{LabelerDID: originADID, Limit: 10})
	if err != nil || len(page.Events) != 5 {
		t.Fatalf("restarted engine duplicated events: %+v, %v", page, err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("restarted engine did not stop")
	}
}

// TestBackfillBoundsOriginsAndDefers checks the development/rollout cap:
// only the first N origins in DID order are scheduled, and the rest report
// an honest deferred status.
func TestBackfillBoundsOriginsAndDefers(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	resolverServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		http.NotFound(writer, request)
	}))
	t.Cleanup(func() { resolverServer.Close() })

	if err := db.UpsertOrigins(ctx, []store.Origin{
		{DID: "did:plc:alpha"}, {DID: "did:plc:beta"}, {DID: "did:plc:gamma"},
	}); err != nil {
		t.Fatal(err)
	}
	engine, err := New(Config{
		Workers: 1, MaxOrigins: 1,
		IdleTimeout:     100 * time.Millisecond,
		RevisitInterval: 200 * time.Millisecond,
		BackoffBase:     50 * time.Millisecond,
		DIDResolver:     resolverServer.URL,
		AllowPrivate:    true,
		Logger:          quietLogger(),
	}, db)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = engine.Run(runCtx) }()

	waitFor(t, "the cap to defer the other origins", func() bool {
		beta, _, err := db.GetOrigin(ctx, "did:plc:beta")
		if err != nil || beta.Status != store.OriginDeferred || !beta.LastAttemptAt.IsZero() {
			return false
		}
		gamma, _, err := db.GetOrigin(ctx, "did:plc:gamma")
		return err == nil && gamma.Status == store.OriginDeferred && gamma.LastAttemptAt.IsZero()
	})
	alpha, _, err := db.GetOrigin(ctx, "did:plc:alpha")
	if err != nil || alpha.Status == store.OriginDeferred {
		t.Fatalf("alpha = %+v, %v", alpha, err)
	}
}

// TestEngineRefusesLocalEndpoints proves the outbound origin guard: with the
// guard enabled, loopback and private endpoints are refused with a recorded
// reason, without any connection being attempted.
func TestEngineRefusesLocalEndpoints(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	resolver := &fakeResolver{documents: map[string]map[string]any{
		"did:plc:loopback": labelerDocument("http://localhost/x"),
		"did:plc:private":  labelerDocument("http://10.0.0.5/x"),
		defendedDID:        labelerDocument("http://127.0.0.1:1"),
	}}
	resolverServer := httptest.NewServer(http.HandlerFunc(resolver.handler))
	t.Cleanup(func() { resolverServer.Close() })

	if err := db.UpsertOrigins(ctx, []store.Origin{
		{DID: "did:plc:loopback"}, {DID: "did:plc:private"}, {DID: defendedDID},
	}); err != nil {
		t.Fatal(err)
	}
	cancel, _ := newEngine(t, db, resolverServer.URL, false, 3)

	for _, refusal := range []struct{ did, because string }{
		{"did:plc:loopback", "not public"},
		{"did:plc:private", "not public"},
		{defendedDID, "port 1 is not a standard web port"},
	} {
		refusal := refusal
		waitFor(t, "the guard to refuse "+refusal.did, func() bool {
			origin, _, err := db.GetOrigin(ctx, refusal.did)
			return err == nil && origin.Status == store.OriginBackoff &&
				strings.Contains(origin.LastError, refusal.because)
		})
	}
	cancel()
}

// TestDidWebResolutionAndSubscribe checks the did:web path end to end against
// a local TLS server: the .well-known document resolves the endpoint, and
// the engine consumes its stream over TLS.
func TestDidWebResolutionAndSubscribe(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	labeler := &fakeLabeler{t: t}
	labeler.add(1, map[string]any{
		"src": "", "uri": "did:plc:web-subject", "val": "weblabel",
		"cts": "2026-03-01T00:00:00Z",
	})
	server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/.well-known/did.json":
			document, err := json.Marshal(labelerDocument("https://" + request.Host))
			if err != nil {
				http.Error(writer, err.Error(), http.StatusInternalServerError)
				return
			}
			_, _ = writer.Write(document)
		default:
			labeler.handler(writer, request)
		}
	}))
	t.Cleanup(func() { server.Close() })

	// did:web identifiers percent-encode the port separator.
	webDID := "did:web:127.0.0.1%3A" + strconv.Itoa(server.Listener.Addr().(*net.TCPAddr).Port)
	labeler.mu.Lock()
	for _, message := range labeler.messages {
		for _, label := range message["labels"].([]map[string]any) {
			label["src"] = webDID
		}
	}
	labeler.mu.Unlock()

	if err := db.UpsertOrigins(ctx, []store.Origin{{DID: webDID}}); err != nil {
		t.Fatal(err)
	}

	engine, err := New(Config{
		Workers: 1, IdleTimeout: 300 * time.Millisecond, RevisitInterval: 500 * time.Millisecond,
		BackoffBase: 100 * time.Millisecond, BackoffMax: time.Second,
		DIDResolver: "https://plc.invalid", AllowPrivate: true, Logger: quietLogger(),
	}, db)
	if err != nil {
		t.Fatal(err)
	}
	// The engine's guarded client must trust the test server's certificate
	// for this local, private-address test.
	transport := &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}
	engine.guarded = &http.Client{Transport: transport}

	runCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = engine.Run(runCtx) }()

	waitFor(t, "the did:web origin to be backfilled over TLS", func() bool {
		origin, _, err := db.GetOrigin(ctx, webDID)
		return err == nil && origin.Cursor == 1 && origin.EndpointSource == "didDocument"
	})
	page, err := db.ListEvents(ctx, store.EventQuery{LabelerDID: webDID, Limit: 10})
	if err != nil || len(page.Events) != 1 || page.Events[0].Value != "weblabel" {
		t.Fatalf("did:web events = %+v, %v", page, err)
	}
	cancel()
}

// TestSubscribeURL builds the labeler stream URL with the durable cursor.
func TestSubscribeURL(t *testing.T) {
	endpointURL, err := subscribeURL(false, "https://labeler.example/base", 42)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := url.Parse(endpointURL)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Scheme != "wss" || parsed.Path != "/base"+subscribePath ||
		parsed.Query().Get("cursor") != "42" {
		t.Fatalf("subscribe URL = %q", endpointURL)
	}
	if _, err := subscribeURL(false, "http://labeler.example:8080", 1); err == nil {
		t.Fatal("non-standard port accepted")
	}
	if _, err := subscribeURL(false, "http://user@labeler.example", 1); err == nil {
		t.Fatal("credentials accepted")
	}
}

// TestBackfillFairnessUnderNonstopStream proves that a single heavy nonstop
// origin cannot starve other origins: once VisitTimeout elapses, the worker
// yields (marking the origin active), services waiting origins, and later
// resumes draining the nonstop origin.
func TestBackfillFairnessUnderNonstopStream(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	nonstopDID := "did:plc:aaa-nonstop"
	waitingDID := "did:plc:zzz-waiting"

	nonstopServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != subscribePath {
			http.NotFound(writer, request)
			return
		}
		cursor, _ := strconv.ParseInt(request.URL.Query().Get("cursor"), 10, 64)
		connection, err := websocket.Accept(writer, request, nil)
		if err != nil {
			t.Errorf("accept nonstop websocket: %v", err)
			return
		}
		defer connection.CloseNow()
		seq := cursor + 1
		ticker := time.NewTicker(15 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-request.Context().Done():
				return
			case <-ticker.C:
				body := map[string]any{
					"seq": seq,
					"labels": []map[string]any{{
						"src": nonstopDID, "uri": "did:plc:subj-" + strconv.FormatInt(seq, 10),
						"val": "spam", "cts": "2026-04-01T00:00:00Z",
					}},
				}
				payload := append(mustCBOR(map[string]any{"op": 1, "t": "#labels"}), mustCBOR(body)...)
				writeCtx, cancel := context.WithTimeout(request.Context(), time.Second)
				err := connection.Write(writeCtx, websocket.MessageBinary, payload)
				cancel()
				if err != nil {
					return
				}
				seq++
			}
		}
	}))
	t.Cleanup(nonstopServer.Close)

	waiting := &fakeLabeler{t: t}
	waiting.add(1, map[string]any{
		"src": waitingDID, "uri": "did:plc:waiting-subj", "val": "ok",
		"cts": "2026-04-01T00:00:00Z",
	})
	waitingServer := httptest.NewServer(http.HandlerFunc(waiting.handler))
	t.Cleanup(waitingServer.Close)

	resolver := &fakeResolver{documents: map[string]map[string]any{
		nonstopDID: labelerDocument(nonstopServer.URL),
		waitingDID: labelerDocument(waitingServer.URL),
	}}
	resolverServer := httptest.NewServer(http.HandlerFunc(resolver.handler))
	t.Cleanup(resolverServer.Close)

	if err := db.UpsertOrigins(ctx, []store.Origin{
		{DID: nonstopDID},
		{DID: waitingDID},
	}); err != nil {
		t.Fatal(err)
	}

	engine, err := New(Config{
		Workers:         1,
		IdleTimeout:     500 * time.Millisecond,
		VisitTimeout:    150 * time.Millisecond,
		RevisitInterval: 10 * time.Second,
		BackoffBase:     100 * time.Millisecond,
		BackoffMax:      time.Second,
		DIDResolver:     resolverServer.URL,
		AllowPrivate:    true,
		Logger:          quietLogger(),
	}, db)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- engine.Run(runCtx) }()

	// With only 1 worker, nonstopDID runs first (DID order), must yield after
	// VisitTimeout as active, and waitingDID must still be served promptly.
	waitFor(t, "nonstop origin to yield and waiting origin to be visited", func() bool {
		a, _, err1 := db.GetOrigin(ctx, nonstopDID)
		b, _, err2 := db.GetOrigin(ctx, waitingDID)
		return err1 == nil && err2 == nil &&
			a.Status == store.OriginActive && a.Cursor > 0 && a.EndpointSource == "didDocument" &&
			b.Cursor == 1
	})

	firstCursor := func() int64 {
		a, _, err := db.GetOrigin(ctx, nonstopDID)
		if err != nil {
			t.Fatal(err)
		}
		return a.Cursor
	}()
	// Once waitingDID is quiet, the worker must resume draining nonstopDID.
	waitFor(t, "nonstop origin to resume after waiting origin finished", func() bool {
		a, _, err := db.GetOrigin(ctx, nonstopDID)
		return err == nil && a.Cursor > firstCursor
	})

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("engine did not stop cleanly")
	}
}

// TestOriginProvenanceAndEndpointRefresh checks bare-host registry hint
// normalization, authoritative DID-document enforcement, mismatched document
// id rejection, and re-resolution of migrated labelers after backoff.
func TestOriginProvenanceAndEndpointRefresh(t *testing.T) {
	// Bare hostnames from the community relay normalize to https:// and still
	// face the full outbound policy.
	if got := normalizeRegistryEndpoint("mod.bsky.app"); got != "https://mod.bsky.app" {
		t.Fatalf("normalized bare host = %q", got)
	}
	if err := validateEndpointURL(false, normalizeRegistryEndpoint("mod.bsky.app")); err != nil {
		t.Fatalf("valid bare host rejected: %v", err)
	}
	for _, bad := range []string{"localhost:443", "10.8.0.51:3280", "bsapp.zsft.net:9377", "ftp://example.com"} {
		if err := validateEndpointURL(false, normalizeRegistryEndpoint(bad)); err == nil {
			t.Fatalf("unsafe registry hint %q passed validation", bad)
		}
	}

	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	noServiceDID := "did:plc:noservice"
	spoofedDID := "did:plc:spoofed"
	movedDID := "did:plc:moved"

	movedLabeler := &fakeLabeler{t: t}
	movedLabeler.add(1, map[string]any{
		"src": movedDID, "uri": "did:plc:subj", "val": "moved",
		"cts": "2026-04-01T00:00:00Z",
	})
	movedServer := httptest.NewServer(http.HandlerFunc(movedLabeler.handler))
	t.Cleanup(movedServer.Close)

	hintServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected connection to registry hint when DID doc lacks AtprotoLabeler")
		http.Error(w, "unexpected", http.StatusInternalServerError)
	}))
	t.Cleanup(hintServer.Close)

	var resolverMu sync.Mutex
	docs := map[string]map[string]any{
		noServiceDID: {"id": noServiceDID, "service": []map[string]any{}},
		spoofedDID: {
			"id": "did:plc:someone-else",
			"service": []map[string]any{{
				"id": "#atproto_labeler", "type": atProtoLabelerType, "serviceEndpoint": movedServer.URL,
			}},
		},
		movedDID: labelerDocument(movedServer.URL),
	}
	resolverServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		resolverMu.Lock()
		doc, ok := docs[strings.TrimPrefix(request.URL.Path, "/")]
		resolverMu.Unlock()
		if !ok {
			http.NotFound(writer, request)
			return
		}
		_ = json.NewEncoder(writer).Encode(doc)
	}))
	t.Cleanup(resolverServer.Close)

	engine, err := New(Config{
		DIDResolver:  resolverServer.URL,
		AllowPrivate: true,
		Logger:       quietLogger(),
	}, db)
	if err != nil {
		t.Fatal(err)
	}

	// An authoritative DID document without AtprotoLabeler must NOT fall back
	// to an unverified registry hint.
	if _, _, err := engine.endpointFor(ctx, store.Origin{
		DID: noServiceDID, Endpoint: hintServer.URL, EndpointSource: "registry",
	}); err == nil || !strings.Contains(err.Error(), "AtprotoLabeler") {
		t.Fatalf("expected refusal for DID doc without AtprotoLabeler, got %v", err)
	}

	// A DID document whose id does not match the requested DID is rejected.
	if _, err := engine.resolveDIDEndpoint(ctx, spoofedDID); err == nil || !strings.Contains(err.Error(), "does not match") {
		t.Fatalf("expected mismatch error for spoofed DID doc, got %v", err)
	}

	// A previously verified didDocument endpoint in backoff must re-resolve so
	// migrated labelers recover.
	endpoint, source, err := engine.endpointFor(ctx, store.Origin{
		DID: movedDID, Endpoint: "http://127.0.0.1:1", EndpointSource: "didDocument",
		Status: store.OriginBackoff, Attempts: 1,
	})
	if err != nil || endpoint != movedServer.URL || source != "didDocument" {
		t.Fatalf("migrated labeler refresh = %q (%q), %v", endpoint, source, err)
	}
}

// TestNetworkSafetyHardening checks IPv6 translation/special-purpose ranges,
// did:web authority parsing, and resolver URL query rejection.
func TestNetworkSafetyHardening(t *testing.T) {
	for _, endpoint := range []string{
		"http://[64:ff9b::127.0.0.1]/x",
		"http://[64:ff9b::169.254.169.254]/x",
		"http://[64:ff9b:1::1]/x",
		"http://[100::1]/x",
		"http://[2001::1]/x",
		"http://[2001:2::1]/x",
		"http://[2002:7f00:1::1]/x",
		"http://[::ffff:127.0.0.1]/x",
		"http://[::ffff:169.254.169.254]/x",
		"http://[::ffff:0:127.0.0.1]/x",
		"http://[::127.0.0.1]/x",
		"http://[fe80::1%25eth0]/x",
		"https://localhost./x",
		"https://api.internal./x",
		"https://printer.local./x",
	} {
		if err := validateEndpointURL(false, endpoint); err == nil {
			t.Fatalf("unsafe IPv6 endpoint %q passed validation", endpoint)
		}
	}

	if err := validateResolverURL("https://plc.directory?foo=bar"); err == nil {
		t.Fatal("resolver URL with query string passed validation")
	}

	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	engine, err := New(Config{AllowPrivate: false, Logger: quietLogger()}, db)
	if err != nil {
		t.Fatal(err)
	}
	for _, badDID := range []string{
		"did:web:localhost",
		"did:web:127.0.0.1",
		"did:web:user%40example.com",
		"did:web:example.com:path",
		"did:web:example.com%3A8080",
	} {
		if _, err := engine.resolveDIDEndpoint(ctx, badDID); err == nil {
			t.Fatalf("unsafe did:web %q was not rejected", badDID)
		}
	}
}

// TestSlingshotResolutionAndPolicy checks Slingshot's
// com.bad-example.identity.resolveService integration for both did:plc and
// did:web, authoritative no-service handling, transient fallback to registry
// hints, and outbound guard enforcement on returned endpoints.
func TestSlingshotResolutionAndPolicy(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	plcDID := "did:plc:slingshotplc"
	webDID := "did:web:labeler.example"
	noServiceDID := "did:plc:slingshotnosvc"
	missingDocDID := "did:plc:slingshotmissing"
	privateEndpointDID := "did:plc:slingshotprivate"

	labelerPLC := &fakeLabeler{t: t}
	labelerPLC.add(1, map[string]any{
		"src": plcDID, "uri": "did:plc:subj-plc", "val": "from-slingshot-plc",
		"cts": "2026-05-01T00:00:00Z",
	})
	plcServer := httptest.NewServer(http.HandlerFunc(labelerPLC.handler))
	t.Cleanup(plcServer.Close)

	labelerWeb := &fakeLabeler{t: t}
	labelerWeb.add(1, map[string]any{
		"src": webDID, "uri": "did:plc:subj-web", "val": "from-slingshot-web",
		"cts": "2026-05-01T00:00:00Z",
	})
	webServer := httptest.NewServer(http.HandlerFunc(labelerWeb.handler))
	t.Cleanup(webServer.Close)

	var seenRequests sync.Map
	slingshotServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != slingshotResolveServicePath {
			t.Errorf("unexpected slingshot path %q", request.URL.Path)
			http.NotFound(writer, request)
			return
		}
		q := request.URL.Query()
		if q.Get("id") != atProtoLabelerServiceID || q.Get("type") != atProtoLabelerType {
			t.Errorf("unexpected slingshot query %q", request.URL.RawQuery)
			http.Error(writer, `{"error":"InvalidRequest","message":"bad query"}`, http.StatusBadRequest)
			return
		}
		did := q.Get("did")
		seenRequests.Store(did, true)
		writer.Header().Set("Content-Type", "application/json")
		switch did {
		case plcDID:
			_ = json.NewEncoder(writer).Encode(map[string]string{"endpoint": plcServer.URL})
		case webDID:
			_ = json.NewEncoder(writer).Encode(map[string]string{"endpoint": webServer.URL})
		case noServiceDID:
			writer.WriteHeader(http.StatusBadRequest)
			_, _ = writer.Write([]byte(`{"error":"InvalidRequest","message":"failed to match identity (and maybe type)"}`))
		case missingDocDID:
			writer.WriteHeader(http.StatusBadRequest)
			_, _ = writer.Write([]byte(`{"error":"InvalidRequest","message":"Failed to get DID doc"}`))
		case privateEndpointDID:
			_ = json.NewEncoder(writer).Encode(map[string]string{"endpoint": "http://10.0.0.5"})
		default:
			writer.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	t.Cleanup(slingshotServer.Close)

	// End-to-end backfill of both did:plc and did:web via Slingshot.
	if err := db.UpsertOrigins(ctx, []store.Origin{
		{DID: plcDID},
		{DID: webDID},
	}); err != nil {
		t.Fatal(err)
	}
	engine, err := New(Config{
		Workers:         2,
		IdleTimeout:     250 * time.Millisecond,
		RevisitInterval: 500 * time.Millisecond,
		BackoffBase:     100 * time.Millisecond,
		BackoffMax:      time.Second,
		DIDResolver:     "https://plc.invalid",
		SlingshotURL:    slingshotServer.URL,
		AllowPrivate:    true,
		Logger:          quietLogger(),
	}, db)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- engine.Run(runCtx) }()

	waitFor(t, "did:plc and did:web origins to backfill via Slingshot", func() bool {
		a, _, err1 := db.GetOrigin(ctx, plcDID)
		b, _, err2 := db.GetOrigin(ctx, webDID)
		return err1 == nil && err2 == nil &&
			a.Cursor == 1 && a.Endpoint == plcServer.URL && a.EndpointSource == "didDocument" &&
			b.Cursor == 1 && b.Endpoint == webServer.URL && b.EndpointSource == "didDocument"
	})
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("engine did not stop cleanly")
	}

	// Authoritative no-service from Slingshot must NOT fall back to the registry hint.
	if _, _, err := engine.endpointFor(ctx, store.Origin{
		DID: noServiceDID, Endpoint: "https://hint.example", EndpointSource: "registry",
	}); err == nil || !strings.Contains(err.Error(), "AtprotoLabeler") {
		t.Fatalf("expected AtprotoLabeler refusal, got %v", err)
	}

	// Transient DID-doc lookup failure falls back to the registry hint.
	endpoint, source, err := engine.endpointFor(ctx, store.Origin{
		DID: missingDocDID, Endpoint: "hint.example", EndpointSource: "registry",
	})
	if err != nil || endpoint != "https://hint.example" || source != "registry" {
		t.Fatalf("transient Slingshot fallback = %q (%q), %v", endpoint, source, err)
	}

	// With the outbound guard enabled, private endpoints returned by Slingshot
	// are refused without falling back to the registry hint, and non-public
	// did:web authorities are rejected before contacting Slingshot.
	guardedEngine, err := New(Config{
		SlingshotURL: slingshotServer.URL,
		AllowPrivate: false,
		Logger:       quietLogger(),
	}, db)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := guardedEngine.endpointFor(ctx, store.Origin{
		DID: privateEndpointDID, Endpoint: "https://hint.example", EndpointSource: "registry",
	}); err == nil || !strings.Contains(err.Error(), "not public") {
		t.Fatalf("expected private endpoint refusal, got %v", err)
	}
	if _, err := guardedEngine.resolveDIDEndpoint(ctx, "did:web:localhost"); err == nil {
		t.Fatal("expected did:web:localhost to be rejected")
	}
	if _, called := seenRequests.Load("did:web:localhost"); called {
		t.Fatal("Slingshot was called for non-public did:web:localhost")
	}
}

// TestIdleBehindKnownHead verifies that an origin which advances its cursor
// during a visit and then pauses past IdleTimeout stays active (instead of
// sleeping for RevisitInterval) while still behind its relay-reported head,
// yet cleanly transitions to quiet when it makes no further progress or
// catches up to the head.
func TestIdleBehindKnownHead(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	did := "did:plc:laggingmod"
	labeler := &fakeLabeler{t: t}
	labeler.add(1, map[string]any{
		"src": did, "uri": "did:plc:subj-1", "val": "porn",
		"cts": "2026-05-01T00:00:00Z",
	})
	srv := httptest.NewServer(http.HandlerFunc(labeler.handler))
	t.Cleanup(srv.Close)

	head := int64(100)
	if err := db.UpsertLabelers(ctx, []store.Labeler{{
		DID: did, Endpoint: srv.URL, Enabled: true, LastUpstreamSeq: &head,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := db.UpsertOrigins(ctx, []store.Origin{{DID: did, Endpoint: srv.URL}}); err != nil {
		t.Fatal(err)
	}

	engine, err := New(Config{
		Workers:         1,
		IdleTimeout:     80 * time.Millisecond,
		VisitTimeout:    2 * time.Second,
		RevisitInterval: time.Hour,
		DIDResolver:     "https://plc.invalid",
		AllowPrivate:    true,
		Logger:          quietLogger(),
	}, db)
	if err != nil {
		t.Fatal(err)
	}

	// Visit 1: advances from cursor 0 -> 1 (< head 100), then hits IdleTimeout.
	// Must stay active so the worker resumes without waiting RevisitInterval.
	o, ok, err := db.GetOrigin(ctx, did)
	if err != nil || !ok {
		t.Fatalf("get origin: %v (ok=%v)", err, ok)
	}
	if o.KnownUpstreamSeq == nil || *o.KnownUpstreamSeq != head {
		t.Fatalf("expected KnownUpstreamSeq=%d, got %v", head, o.KnownUpstreamSeq)
	}
	out1, err := engine.consume(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	if out1.Status != store.OriginActive {
		t.Fatalf("visit 1 status = %q, want %q", out1.Status, store.OriginActive)
	}

	// Visit 2: re-visited at cursor 1 (< head 100), no new frames arrive before
	// IdleTimeout. Must transition to quiet so it never busy-loops.
	o, _, err = db.GetOrigin(ctx, did)
	if err != nil {
		t.Fatal(err)
	}
	if o.Cursor != 1 {
		t.Fatalf("cursor after visit 1 = %d, want 1", o.Cursor)
	}
	out2, err := engine.consume(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	if out2.Status != store.OriginQuiet {
		t.Fatalf("visit 2 status = %q, want %q", out2.Status, store.OriginQuiet)
	}

	// Visit 3: reaches head (seq 100), then hits IdleTimeout. Must be quiet.
	labeler.add(100, map[string]any{
		"src": did, "uri": "did:plc:subj-100", "val": "porn",
		"cts": "2026-05-01T00:01:00Z",
	})
	out3, err := engine.consume(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	if out3.Status != store.OriginQuiet {
		t.Fatalf("visit 3 status = %q, want %q", out3.Status, store.OriginQuiet)
	}
}

func TestSchedulePrioritizesActiveOverQuiet(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	quietDID := "did:plc:aaa-quiet"
	activeDID := "did:plc:zzz-active"

	var order []string
	var mu sync.Mutex
	record := func(did string) http.HandlerFunc {
		return func(writer http.ResponseWriter, request *http.Request) {
			mu.Lock()
			order = append(order, did)
			mu.Unlock()
			http.Error(writer, "done", http.StatusServiceUnavailable)
		}
	}
	quietSrv := httptest.NewServer(record(quietDID))
	t.Cleanup(quietSrv.Close)
	activeSrv := httptest.NewServer(record(activeDID))
	t.Cleanup(activeSrv.Close)

	if err := db.UpsertOrigins(ctx, []store.Origin{
		{DID: quietDID, Endpoint: quietSrv.URL},
		{DID: activeDID, Endpoint: activeSrv.URL},
	}); err != nil {
		t.Fatal(err)
	}
	// Mark quiet origin first (older LastAttemptAt), then active origin (newer LastAttemptAt).
	if err := db.MarkOriginResult(ctx, quietDID, store.OriginOutcome{Status: store.OriginQuiet}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	if err := db.MarkOriginResult(ctx, activeDID, store.OriginOutcome{Status: store.OriginActive}); err != nil {
		t.Fatal(err)
	}

	engine, err := New(Config{
		Workers:         1,
		IdleTimeout:     50 * time.Millisecond,
		RevisitInterval: time.Millisecond, // both origins are due immediately
		BackoffBase:     time.Hour,
		BackoffMax:      time.Hour,
		DIDResolver:     "https://plc.invalid",
		AllowPrivate:    true,
		Logger:          quietLogger(),
	}, db)
	if err != nil {
		t.Fatal(err)
	}

	slots := make(chan struct{}, 1)
	slotFreed := make(chan struct{}, 1)
	state := &engineState{visiting: map[string]bool{}, backoff: map[string]time.Time{}}
	var wg sync.WaitGroup
	engine.dispatch(ctx, slots, slotFreed, state, &wg)
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(order) != 1 || order[0] != activeDID {
		t.Fatalf("first dispatched origin = %v, want [%s]", order, activeDID)
	}
}

// TestBatchFlushDoesNotCloseWebSocket verifies that flushing a partial batch
// after originBatchFlushDelay does not cancel or close the underlying
// coder/websocket connection while waiting for subsequent frames.
func TestBatchFlushDoesNotCloseWebSocket(t *testing.T) {
	prevFlush := originBatchFlushDelay
	originBatchFlushDelay = 30 * time.Millisecond
	t.Cleanup(func() { originBatchFlushDelay = prevFlush })

	ctx := context.Background()
	db, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	did := "did:plc:slowbatch"
	srv := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != subscribePath {
			http.NotFound(writer, request)
			return
		}
		conn, err := websocket.Accept(writer, request, nil)
		if err != nil {
			t.Errorf("accept websocket: %v", err)
			return
		}
		defer conn.CloseNow()

		send := func(seq int64, subj string) error {
			body := map[string]any{
				"seq": seq,
				"labels": []map[string]any{{
					"src": did, "uri": subj, "val": "ok",
					"cts": "2026-05-01T00:00:00Z",
				}},
			}
			payload := append(mustCBOR(map[string]any{"op": 1, "t": "#labels"}), mustCBOR(body)...)
			wctx, cancel := context.WithTimeout(request.Context(), time.Second)
			defer cancel()
			return conn.Write(wctx, websocket.MessageBinary, payload)
		}

		if err := send(1, "did:plc:subj-1"); err != nil {
			return
		}
		// Pause longer than originBatchFlushDelay (30ms) so the partial batch
		// flushes mid-stream, then send a second frame on the same socket.
		select {
		case <-request.Context().Done():
			return
		case <-time.After(80 * time.Millisecond):
		}
		if err := send(2, "did:plc:subj-2"); err != nil {
			return
		}
		<-request.Context().Done()
	}))
	t.Cleanup(srv.Close)

	if err := db.UpsertOrigins(ctx, []store.Origin{{DID: did, Endpoint: srv.URL}}); err != nil {
		t.Fatal(err)
	}
	engine, err := New(Config{
		Workers:      1,
		IdleTimeout:  200 * time.Millisecond,
		VisitTimeout: 2 * time.Second,
		DIDResolver:  "https://plc.invalid",
		AllowPrivate: true,
		Logger:       quietLogger(),
	}, db)
	if err != nil {
		t.Fatal(err)
	}
	o, ok, err := db.GetOrigin(ctx, did)
	if err != nil || !ok {
		t.Fatalf("get origin: %v (ok=%v)", err, ok)
	}
	outcome, err := engine.consume(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	if outcome.Status != store.OriginQuiet || outcome.LastError != "" {
		t.Fatalf("outcome = %+v, want quiet with no error", outcome)
	}
	after, _, err := db.GetOrigin(ctx, did)
	if err != nil {
		t.Fatal(err)
	}
	if after.Cursor != 2 || after.LabelsApplied != 2 {
		t.Fatalf("after consume: cursor=%d applied=%d, want 2/2", after.Cursor, after.LabelsApplied)
	}
}

func mustCBOR(value any) []byte {
	encoded, err := cbor.Marshal(value)
	if err != nil {
		panic(err)
	}
	return encoded
}
