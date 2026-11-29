// Package postindex looks up just the repository records targeted by labels.
// Its durable queue is independent of relay and origin replay.
package postindex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"

	"labelview/internal/labelutil"
	"labelview/internal/store"
)

const (
	DefaultURL     = "https://slingshot.aly.town"
	DefaultWorkers = 8
)

type Index struct {
	endpoint   string
	workers    int
	db         *store.Store
	http       *http.Client
	logger     *slog.Logger
	errorDelay time.Duration
}

func New(origin string, db *store.Store, logger *slog.Logger) (*Index, error) {
	return NewWithWorkers(origin, DefaultWorkers, db, logger)
}

func NewWithWorkers(origin string, workers int, db *store.Store, logger *slog.Logger) (*Index, error) {
	u, err := url.Parse(origin)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, errors.New("post resolver must be an HTTP(S) origin")
	}
	if workers < 0 {
		return nil, errors.New("post worker count must be nonnegative")
	}
	if workers == 0 {
		workers = DefaultWorkers
	}
	u.Path = "/xrpc/blue.microcosm.repo.getRecordByUri"
	transport := &http.Transport{
		ForceAttemptHTTP2:   true,
		MaxIdleConns:        workers * 2,
		MaxIdleConnsPerHost: workers * 2,
		IdleConnTimeout:     90 * time.Second,
	}
	return &Index{
		endpoint:   u.String(),
		workers:    workers,
		db:         db,
		http:       &http.Client{Timeout: 15 * time.Second, Transport: transport},
		logger:     logger,
		errorDelay: 5 * time.Second,
	}, nil
}

// Run processes due post lookups in batches with bounded concurrency,
// committing each batch in one SQLite transaction. A completely failed batch
// backs off briefly so a resolver outage does not burn through the backlog.
func (i *Index) Run(ctx context.Context) {
	batchSize := i.workers * 2
	for ctx.Err() == nil {
		delay := time.Second
		uris, err := i.db.DuePosts(ctx, time.Now(), batchSize)
		if err == nil && len(uris) > 0 {
			results := make([]store.PostLookupResult, len(uris))
			errs := make([]error, len(uris))
			sem := make(chan struct{}, i.workers)
			var wg sync.WaitGroup
			for idx, uri := range uris {
				sem <- struct{}{}
				wg.Go(func() {
					defer func() { <-sem }()
					post, lookupErr := i.lookup(ctx, uri)
					next := time.Now().Add(24 * time.Hour)
					if lookupErr != nil {
						next = time.Now().Add(10 * time.Minute)
					}
					results[idx] = store.PostLookupResult{URI: uri, Post: post, Next: next}
					errs[idx] = lookupErr
				})
			}
			wg.Wait()
			if ctx.Err() != nil {
				return
			}
			if dbErr := i.db.SavePostLookups(ctx, results); dbErr != nil {
				err = dbErr
			} else {
				var firstErr error
				failedCount := 0
				for _, lookupErr := range errs {
					if lookupErr != nil {
						failedCount++
						if firstErr == nil {
							firstErr = lookupErr
						}
					}
				}
				if failedCount == len(uris) {
					err = firstErr
				} else if len(uris) == batchSize {
					delay = 0
				} else {
					delay = 100 * time.Millisecond
				}
			}
		}
		if err != nil && ctx.Err() == nil {
			i.logger.WarnContext(ctx, "post metadata lookup delayed", "error", err)
			delay = i.errorDelay
		}
		if delay == 0 {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func (i *Index) visit(ctx context.Context, uri string) error {
	post, err := i.lookup(ctx, uri)
	next := time.Now().Add(24 * time.Hour)
	if err != nil {
		next = time.Now().Add(10 * time.Minute)
	}
	if dbErr := i.db.SavePostLookup(ctx, uri, post, next); dbErr != nil {
		return dbErr
	}
	return err
}

func isPermanentMiss(statusCode int, xrpcError, message string) bool {
	if statusCode != http.StatusBadRequest && statusCode != http.StatusNotFound {
		return false
	}
	switch xrpcError {
	case "RecordNotFound", "RepoNotFound", "RepoTakendown", "RepoDeactivated":
		return true
	case "InvalidRequest":
		lower := strings.ToLower(message)
		for _, needle := range []string{
			"could not find repo",
			"could not locate record",
			"takendown",
			"deactivated",
			"failed to get did doc",
			"invalid did",
		} {
			if strings.Contains(lower, needle) {
				return true
			}
		}
	}
	return false
}

func (i *Index) lookup(ctx context.Context, uri string) (*store.IndexedPost, error) {
	parsed, err := syntax.ParseATURI(uri)
	if err != nil || parsed.Collection() != "app.bsky.feed.post" || parsed.RecordKey() == "" {
		return &store.IndexedPost{}, nil
	}
	req, err := http.NewRequestWithContext(ctx, "GET", i.endpoint+"?"+url.Values{"at_uri": {uri}}.Encode(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := i.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var failure struct {
			Error   string `json:"error"`
			Message string `json:"message"`
		}
		_ = json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&failure)
		if isPermanentMiss(resp.StatusCode, failure.Error, failure.Message) {
			return &store.IndexedPost{}, nil
		}
		if failure.Message != "" {
			return nil, fmt.Errorf("record lookup HTTP %d: %s (%s)", resp.StatusCode, failure.Error, failure.Message)
		}
		return nil, fmt.Errorf("record lookup HTTP %d: %s", resp.StatusCode, failure.Error)
	}
	var record struct {
		URI   string
		CID   string
		Value struct {
			Type      string `json:"$type"`
			CreatedAt string
		}
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&record); err != nil {
		return nil, err
	}
	if record.URI != uri || record.Value.Type != "app.bsky.feed.post" {
		return nil, errors.New("record lookup returned a different post")
	}
	if _, err := syntax.ParseCID(record.CID); err != nil {
		return nil, err
	}
	instant, fraction, err := labelutil.ParseTimestamp(record.Value.CreatedAt)
	if err != nil {
		return nil, err
	}
	return &store.IndexedPost{URI: uri, CID: record.CID, CreatedAt: labelutil.CreationKey(instant, fraction)}, nil
}
