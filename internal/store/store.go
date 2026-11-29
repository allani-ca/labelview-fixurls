package store

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"time"

	"github.com/pressly/goose/v3"
	_ "modernc.org/sqlite"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

var (
	ErrInvalidCursor = errors.New("invalid event page cursor")
	ErrInvalidLimit  = errors.New("page limit must be between 1 and 200")
	ErrRelayMismatch = errors.New("database already bound to another relay")
)

// defaultLabelerLimit is the page size used when a labeler query omits one.
const defaultLabelerLimit = 100

type Store struct {
	db *sql.DB
}

type Labeler struct {
	DID             string
	Endpoint        string
	Source          string
	Enabled         bool
	CreatedAt       time.Time
	UpdatedAt       time.Time
	LastUpstreamSeq *int64
	Declarations    []string
}

type LabelerQuery struct {
	// AfterDID resumes the listing strictly after this DID, in DID order.
	AfterDID string
	// Limit selects the page size; zero uses a default page size.
	Limit int
}

type LabelerPage struct {
	Labelers []Labeler
	// NextDID is the DID to resume from; empty when the listing is complete.
	NextDID string
}

type Event struct {
	ID               int64
	Sequence         int64
	UpstreamSequence int64
	BatchPosition    int
	Signature        []byte
	LabelerDID       string
	SubjectURI       string
	SubjectCID       string
	Value            string
	Negated          bool
	CreatedAt        time.Time
	// CreatedKey orders the event by creation time with full fractional
	// precision. Empty derives a nanosecond key from CreatedAt.
	CreatedKey string
	ReceivedAt time.Time
	ExpiresAt  *time.Time
	// RawCBOR is the label's original CBOR encoding as delivered, or nil when
	// the source did not preserve it.
	RawCBOR []byte
}

// ViaRelay and ViaOrigin identify which channel delivered an event: the
// sequenced relay stream, or the labeler's own subscribeLabels backfill.
const (
	ViaRelay  = 0
	ViaOrigin = 1
)

type Service struct {
	LabelerDID string
	Operation  string
	Collection string
	Record     []byte
	// DiscoverOrigin records LabelerDID as a backfill origin atomically
	// inside ApplyFrame when Operation is create or update.
	DiscoverOrigin bool
}

// ServiceEvent is a stored service declaration event.
type ServiceEvent struct {
	Sequence   int64
	LabelerDID string
	Operation  string
	Collection string
	Record     []byte
	ReceivedAt time.Time
}

type Frame struct {
	Sequence   int64
	ReceivedAt time.Time
	Events     []Event
	Labelers   []Labeler
	Service    *Service
	Gaps       []Gap
}

type Gap struct {
	FromSequence int64
	ToSequence   int64
	Reason       string
	DetectedAt   time.Time
}

// Quarantine durably records one deterministically rejected relay frame so
// the cursor can advance past it without losing the raw bytes or the reason.
type Quarantine struct {
	Sequence   int64
	Reason     string
	Raw        []byte
	ReceivedAt time.Time
	Gaps       []Gap
}

// QuarantinedFrame is one stored quarantine record.
type QuarantinedFrame struct {
	Sequence   int64
	Reason     string
	Raw        []byte
	ReceivedAt time.Time
}

// InvalidRegistryEntry is one registry entry that could not be converted.
// DID is the entry's did field when it could be extracted, for keeping the
// last known good row.
type InvalidRegistryEntry struct {
	DID    string
	Reason string
	Raw    []byte
}

// Delisted is a tombstone: a DID an authoritative registry snapshot removed.
type Delisted struct {
	DID        string
	DelistedAt time.Time
}

// Origin statuses reported by the backfill engine.
const (
	OriginPending         = "pending"
	OriginActive          = "active"
	OriginQuiet           = "quiet"
	OriginBackoff         = "backoff"
	OriginDeferred        = "deferred"
	OriginHistoryStart    = "start"
	OriginHistoryRetained = "retained"
	OriginHistoryUnknown  = "unknown"
)

// Origin is one labeler whose own subscribeLabels stream is backfilled
// independently of the relay mirror.
type Origin struct {
	DID              string
	Endpoint         string
	EndpointSource   string
	Status           string
	Cursor           int64
	LatestSeq        *int64
	EarliestSeq      *int64
	LabelsApplied    int64
	LabelsDuplicated int64
	RejectedMessages int64
	LastEventAt      time.Time
	LastAttemptAt    time.Time
	Attempts         int64
	LastError        string
	DiscoveredAt     time.Time
	DiscoverySource  string
}

type OriginQuery struct {
	// AfterDID resumes the listing strictly after this DID, in DID order.
	AfterDID string
	// Limit selects the page size; zero uses a default page size.
	Limit int
}

type OriginPage struct {
	Origins []Origin
	// NextDID is the DID to resume from; empty when the listing is complete.
	NextDID string
}

// OriginFrame is one origin subscribeLabels message to apply atomically.
type OriginFrame struct {
	DID        string
	Seq        int64
	Events     []Event
	ReceivedAt time.Time
	// RejectedReason, when non-empty, marks a deterministically malformed
	// message: the origin cursor advances past it and the rejection is
	// counted, but no events are applied.
	RejectedReason string
}

// OriginOutcome records one backfill visit's result.
type OriginOutcome struct {
	Status           string
	Attempts         int64
	LastError        string
	ResolvedEndpoint string
	ResolvedSource   string
}

type State struct {
	Cursor          int64
	LastFrameAt     time.Time
	GapCount        int64
	LastGap         *Gap
	QuarantineCount int64
}

type EventQuery struct {
	// Subject selects labels received by a DID (including its profile record) or a specific record.
	Subject    string
	LabelerDID string
	BeforeID   int64
	Limit      int
}

type EventPage struct {
	Events       []Event
	NextBeforeID int64
}

func Open(ctx context.Context, path string) (*Store, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open SQLite database: %w", err)
	}

	// Keep transactions serialized and keep in-memory databases on one connection.
	db.SetMaxOpenConns(1)
	if err := migrate(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db}, nil
}

func migrate(ctx context.Context, db *sql.DB) error {
	migrations, err := fs.Sub(migrationFiles, "migrations")
	if err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, "PRAGMA busy_timeout = 5000; PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA temp_store = MEMORY"); err != nil {
		return fmt.Errorf("configure SQLite database: %w", err)
	}
	provider, err := goose.NewProvider(goose.DialectSQLite3, db, migrations)
	if err != nil {
		return fmt.Errorf("create migration provider: %w", err)
	}
	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("migrate SQLite database: %w", err)
	}
	return nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) BindRelay(ctx context.Context, identity string) error {
	if identity == "" {
		return errors.New("relay identity is required")
	}
	result, err := s.db.ExecContext(ctx, `
		UPDATE relay_state SET identity = ? WHERE singleton = 1 AND identity IN ('', ?)`,
		identity, identity)
	if err != nil {
		return fmt.Errorf("bind relay: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected != 1 {
		return ErrRelayMismatch
	}
	return nil
}

// Fixed-width UTC timestamps preserve chronological order in SQLite's text index.
const timestampFormat = "2006-01-02T15:04:05.000000000Z"

// Creation keys order label events by creation time in plain text comparison:
// the UTC timestamp through seconds, then the original fractional-second
// digits padded to a fixed width, so ordering holds even for fractions beyond
// the nanosecond precision time.Time keeps (Go silently truncates longer
// fractions when parsing).
const (
	// CreationKeyFractionDigits is the fixed width of a creation key's
	// fractional part.
	CreationKeyFractionDigits = 30
	// CreationKeyFormat formats a creation key's UTC seconds prefix.
	CreationKeyFormat = "2006-01-02T15:04:05"
	// nanoCreationKeyFormat derives a key when only a parsed time is known.
	nanoCreationKeyFormat = CreationKeyFormat + ".000000000"
)

// creationKeyFromTime derives a nanosecond-precision creation key. Callers
// that still hold the original timestamp text should build the key from its
// fraction digits instead.
func creationKeyFromTime(value time.Time) string {
	return value.UTC().Format(nanoCreationKeyFormat) +
		strings.Repeat("0", CreationKeyFractionDigits-9)
}

func encodeTime(value time.Time) string {
	if value.IsZero() {
		return ""
	}
	return value.UTC().Format(timestampFormat)
}

func decodeTime(value string) (time.Time, error) {
	if value == "" {
		return time.Time{}, nil
	}
	return time.Parse(timestampFormat, value)
}
