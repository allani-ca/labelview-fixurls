package store

import (
	"context"
	"strings"
	"time"
)

// IndexedPost contains the metadata needed to page by post creation time.
// The record body stays at the repository.
type IndexedPost struct {
	ID        int64  `json:"-"`
	URI       string `json:"uri"`
	CID       string `json:"cid"`
	CreatedAt string `json:"createdAt"`
}

type PostPosition struct {
	CreatedAt string `json:"time"`
	ID        int64  `json:"id"`
}

// PostLookupResult is one post metadata lookup outcome for batch persistence.
type PostLookupResult struct {
	URI  string
	Post *IndexedPost
	Next time.Time
}

func (s *Store) ListLabeledPosts(ctx context.Context, author string, before PostPosition, limit int) ([]IndexedPost, *PostPosition, error) {
	if limit < 1 || limit > 200 {
		return nil, nil, ErrInvalidLimit
	}
	statement := `SELECT id, uri, cid, created_at FROM labeled_posts
        WHERE author = ? AND created_at != ''
          AND EXISTS (SELECT 1 FROM label_events
              WHERE subject_uri = labeled_posts.uri AND subject_cid IN ('', labeled_posts.cid))`
	args := []any{author}
	if before.ID > 0 {
		statement += " AND (created_at, id) < (?, ?)"
		args = append(args, NormalizeCreationKey(before.CreatedAt), before.ID)
	}
	rows, err := s.db.QueryContext(ctx, statement+" ORDER BY created_at DESC, id DESC LIMIT ?", append(args, limit+1)...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	posts := []IndexedPost{}
	for rows.Next() {
		if len(posts) == limit {
			last := posts[limit-1]
			return posts, &PostPosition{last.CreatedAt, last.ID}, nil
		}
		var p IndexedPost
		if err := rows.Scan(&p.ID, &p.URI, &p.CID, &p.CreatedAt); err != nil {
			return nil, nil, err
		}
		if p.CreatedAt != "" && !strings.HasSuffix(p.CreatedAt, "Z") {
			p.CreatedAt += "Z"
		}
		posts = append(posts, p)
	}
	return posts, nil, rows.Err()
}

func (s *Store) DuePosts(ctx context.Context, now time.Time, limit int) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT uri FROM labeled_posts WHERE next_lookup <= ? ORDER BY next_lookup, id LIMIT ?", now.Unix(), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var uris []string
	for rows.Next() {
		var uri string
		if err := rows.Scan(&uri); err != nil {
			return nil, err
		}
		uris = append(uris, uri)
	}
	return uris, rows.Err()
}

// SavePostLookup updates metadata on a definitive response. A transient lookup
// failure only reschedules the post, preserving its last known timestamp.
func (s *Store) SavePostLookup(ctx context.Context, uri string, post *IndexedPost, next time.Time) error {
	return s.SavePostLookups(ctx, []PostLookupResult{{URI: uri, Post: post, Next: next}})
}

// SavePostLookups persists a batch of post metadata lookup outcomes in one
// SQLite transaction.
func (s *Store) SavePostLookups(ctx context.Context, results []PostLookupResult) error {
	if len(results) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, r := range results {
		if r.Post == nil {
			if _, err := tx.ExecContext(ctx, "UPDATE labeled_posts SET next_lookup=? WHERE uri=?", r.Next.Unix(), r.URI); err != nil {
				return err
			}
			continue
		}
		createdAt := NormalizeCreationKey(r.Post.CreatedAt)
		if _, err := tx.ExecContext(ctx, "UPDATE labeled_posts SET cid=?, created_at=?, next_lookup=? WHERE uri=?", r.Post.CID, createdAt, r.Next.Unix(), r.URI); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) RequeuePosts(ctx context.Context, author string) (int64, error) {
	statement := "UPDATE labeled_posts SET next_lookup=0"
	var args []any
	if author != "" {
		statement += " WHERE author=?"
		args = append(args, author)
	}
	result, err := s.db.ExecContext(ctx, statement, args...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}
