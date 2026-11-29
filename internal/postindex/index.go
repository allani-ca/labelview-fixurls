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
	"sync"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"labelview/internal/labelutil"
	"labelview/internal/store"
)

const DefaultURL = "https://slingshot.aly.town"

type Index struct {
	endpoint string
	db       *store.Store
	http     *http.Client
	logger   *slog.Logger
}

func New(origin string, db *store.Store, logger *slog.Logger) (*Index, error) {
	u, err := url.Parse(origin)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, errors.New("post resolver must be an HTTP(S) origin")
	}
	u.Path = "/xrpc/blue.microcosm.repo.getRecordByUri"
	return &Index{endpoint: u.String(), db: db, http: &http.Client{Timeout: 15 * time.Second}, logger: logger}, nil
}

// Four concurrent reads bound the load on the resolver. A failed batch gets
// a delay so a resolver outage does not burn through the backlog.
func (i *Index) Run(ctx context.Context) {
	for ctx.Err() == nil {
		delay := time.Second
		uris, err := i.db.DuePosts(ctx, time.Now(), 4)
		if err == nil && len(uris) > 0 {
			var workers sync.WaitGroup
			failures := make(chan error, len(uris))
			for _, uri := range uris {
				workers.Go(func() {
					if err := i.visit(ctx, uri); err != nil {
						failures <- err
					}
				})
			}
			workers.Wait()
			close(failures)
			if len(failures) == len(uris) {
				err = <-failures
			} else {
				delay = 100 * time.Millisecond
			}
		}
		if err != nil && ctx.Err() == nil {
			i.logger.WarnContext(ctx, "post metadata lookup delayed", "error", err)
			delay = 5 * time.Second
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
		var failure struct{ Error string }
		_ = json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&failure)
		if failure.Error == "RecordNotFound" && (resp.StatusCode == 400 || resp.StatusCode == 404) {
			return &store.IndexedPost{}, nil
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
	return &store.IndexedPost{URI: uri, CID: record.CID, CreatedAt: labelutil.CreationKey(instant, fraction) + "Z"}, nil
}
