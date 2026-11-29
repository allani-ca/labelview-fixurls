# Reference

## Command-line flags and environment variables

CLI flags take precedence over environment variables. Empty environment variables fall back to the default value. Invalid boolean, integer, or duration environment variables exit with status `2`. Invalid URLs, negative limits or durations, or invalid collection NSIDs exit with status `1` on startup.

| Flag                    | Environment variable             | Default                                                 | Description                                                                                                                                                                      |
| ----------------------- | -------------------------------- | ------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `-relay-url`            | `LABELVIEW_RELAY_URL`            | `https://relay.labeler.community`                       | Community labeler relay base URL. Must be HTTP or HTTPS with no credentials, query, or fragment.                                                                                 |
| `-db`                   | `LABELVIEW_DB`                   | `labelview.db` (`Dockerfile` sets `/data/labelview.db`) | SQLite database file path. Migrations run automatically on startup.                                                                                                              |
| `-addr`                 | `LABELVIEW_ADDR`                 | `:8080`                                                 | TCP listen address for the HTTP server.                                                                                                                                          |
| `-bootstrap-events`     | `LABELVIEW_BOOTSTRAP_EVENTS`     | `0` (uses `100000`)                                     | Maximum relay events replayed behind `head_seq` on a fresh database. Ignored once a cursor is stored.                                                                            |
| `-backfill`             | `LABELVIEW_BACKFILL`             | `true`                                                  | Enables the per-labeler origin backfill engine. Origin discovery runs even when `false`.                                                                                         |
| `-backfill-workers`     | `LABELVIEW_BACKFILL_WORKERS`     | `8`                                                     | Maximum concurrent labeler `subscribeLabels` connections.                                                                                                                        |
| `-backfill-max-origins` | `LABELVIEW_BACKFILL_MAX_ORIGINS` | `0`                                                     | Backfills at most the first `N` discovered origins in DID order. `0` backfills all discovered origins.                                                                           |
| `-backfill-idle`        | `LABELVIEW_BACKFILL_IDLE`        | `1m0s`                                                  | Time a quiet origin stream holds a worker before releasing it as `quiet`.                                                                                                        |
| `-backfill-visit`       | `LABELVIEW_BACKFILL_VISIT`       | `2m0s`                                                  | Maximum time an active origin stream holds a worker before yielding as `active`.                                                                                                 |
| `-backfill-revisit`     | `LABELVIEW_BACKFILL_REVISIT`     | `10m0s`                                                 | Interval before revisiting a `quiet` origin.                                                                                                                                     |
| `-backfill-collections` | `LABELVIEW_BACKFILL_COLLECTIONS` | `app.bsky.labeler.service`                              | Comma-separated declaration collection NSIDs that mark `#service` `create` and `update` frames as backfill origins.                                                              |
| `-did-resolver`         | `LABELVIEW_DID_RESOLVER`         | `https://plc.directory`                                 | Base URL for `did:plc` DID document resolution via `GET /{did}` when `-slingshot-url` is unset. Must be HTTP or HTTPS with no credentials, query, or fragment.                   |
| `-slingshot-url`        | `LABELVIEW_SLINGSHOT_URL`        | _(unset)_                                               | Optional Slingshot base URL for `did:plc` and `did:web` resolution via `com.bad-example.identity.resolveService`. Must be HTTP or HTTPS with no credentials, query, or fragment. |
| `-record-resolver`      | `LABELVIEW_RECORD_RESOLVER`      | `https://slingshot.aly.town`                            | Slingshot origin serving `blue.microcosm.repo.getRecordByUri` for labeled record metadata enrichment across all lexicons. Pass `-record-resolver=""` to disable.                 |
| `-record-workers`       | `LABELVIEW_RECORD_WORKERS`       | `8`                                                     | Maximum concurrent labeled record metadata lookups.                                                                                                                              |
| `-sqlite-cache-mb`      | `LABELVIEW_SQLITE_CACHE_MB`      | `64`                                                    | SQLite writer page cache size (`PRAGMA cache_size`) in MiB.                                                                                                                      |
| `-sqlite-read-conns`    | `LABELVIEW_SQLITE_READ_CONNS`    | `8`                                                     | Concurrent read-only SQLite WAL connections opened for file-backed databases so HTTP reads never queue behind writes.                                                            |
| `-store-raw-cbor`       | `LABELVIEW_STORE_RAW_CBOR`       | `true`                                                  | Persist verbatim label CBOR in `label_events.raw_cbor`. Set `false` to save disk space when raw CBOR archival is not needed.                                                     |
| `-store-signatures`     | `LABELVIEW_STORE_SIGNATURES`     | `true`                                                  | Persist label cryptographic signatures in `label_events.signature`. Set `false` to save disk space when signature archival is not needed.                                        |

The `-reindex-records` command queues every stored labeled record URI for lookup and exits with the count. Use `-reindex-repo <DID>` to queue only that repository.

## HTTP and XRPC API

All endpoints accept only `GET`, `HEAD`, and `OPTIONS`, return `Access-Control-Allow-Origin: *`, and reject unknown query parameters. Successful `/xrpc/` queries coalesce identical concurrent in-flight requests and return public `Cache-Control` headers (`max-age=15, s-maxage=30, stale-while-revalidate=60`, or `max-age=60, s-maxage=300, stale-while-revalidate=600` for cursor-paginated event history); `/healthz` and error responses return `Cache-Control: no-store`. Query strings longer than 12 KiB return `InvalidRequest`.

XRPC methods live under `/xrpc/` in the `town.aly.labelview` namespace with Lexicon schemas in `lexicon/town/aly/labelview/`. AT Protocol `bytes` fields (`signature` and `rawLabel`) serialize as `{"$bytes": "<base64>"}`.

### `GET /xrpc/town.aly.labelview.getLabelers`

Lists labelers in the mirrored registry in ascending DID order.

Parameters:

- `limit`: Optional integer from `1` to `200`. Default `50`.
- `cursor`: Optional opaque continuation token bound to `getLabelers`.

Response (`200 OK`):

- `labelers`: Array of `town.aly.labelview.defs#labeler` objects (`did`, `enabled`, `declarations`, and optional `endpoint`, `source`, `createdAt`, `updatedAt`, `lastUpstreamSeq`).
- `cursor`: Present only when another page exists.

Errors: `InvalidRequest` (`400`, or `405` on disallowed HTTP method), `InvalidCursor` (`400`), `InternalServerError` (`500`).

### `GET /xrpc/town.aly.labelview.getLabeler`

Returns one labeler's registry record.

Parameters:

- `labeler`: Required DID (`format: did`).

Response (`200 OK`):

- `labeler`: `town.aly.labelview.defs#labeler` object.

Errors: `InvalidRequest` (`400` or `405`), `LabelerNotFound` (`404`), `InternalServerError` (`500`).

### `GET /xrpc/town.aly.labelview.getSubjectEvents`

Pass `subject` as a DID or a record AT-URI. A DID includes labels targeting the account itself and its `app.bsky.actor.profile/self` record. A record URI matches exactly. Optionally pass repeatable `labeler` DID parameters to filter results to specific labelers, and `reverse=true` to return events oldest-first instead of newest-first. Accepts `limit` (`1`–`200`, default `50`) and an opaque `cursor` bound to the query parameters. Unknown subjects return an empty array.

### `GET /xrpc/town.aly.labelview.getLabelerValues`

Lists distinct label values emitted by a labeler DID across all target types (accounts, profiles, posts, lists, and other records), ordered newest activity first (ties broken by ascending label value). Includes undeclared, deprecated, and system label values (such as `!hide` or `!warn`) observed in mirrored history.

Parameters:

- `labeler`: Required issuer DID (`format: did`).
- `limit`: Optional integer from `1` to `200`. Default `50`.
- `cursor`: Optional opaque continuation cursor bound to `labeler`.

Response (`200 OK`):

- `values`: Array of `{ "value": "<string>", "appliedCount": <int>, "negatedCount": <int>, "firstSeenAt": "<datetime>", "latestActivityAt": "<datetime>" }` objects. Unknown labelers return an empty array.
- `cursor`: Present only when another page exists.

Coverage caveats: values, counts, and timestamps reflect only events mirrored into SQLite; relay gaps or incomplete origin backfill can omit values or undercount events until coverage is complete.

Errors: `InvalidRequest` (`400` or `405`), `InvalidCursor` (`400`), `InternalServerError` (`500`).

### `GET /xrpc/town.aly.labelview.getLabelTargets`

Lists active targets for one issuer and label value across accounts and all record collections. Results are ordered by the creation time of the most recent still-active application. The account DID and its profile record resolve removals and expirations independently. If either still has the label, the account appears once. A version-specific profile label qualifies only when its CID matches the indexed profile version. Other record targets retain their AT-URI and optional version CID. Their removals and expirations resolve per URI and CID.

Parameters:

- `labeler`: Required issuer DID (`format: did`).
- `value`: Required non-empty exact label value.
- `type`: Optional repeatable target kind filter (`"account"` and/or `"record"`).
- `collection`: Optional repeatable collection NSID filter for record targets (for example `app.bsky.feed.post`, `app.bsky.graph.list`).
  - Omitting both `type` and `collection` returns active accounts and active records across all collections.
  - Passing `type=account` returns only accounts; passing `collection=...` restricts records to those collections (combine with `type=account` to include accounts alongside specific collections).
- `limit`: Optional integer from `1` to `200`. Default `50`.
- `cursor`: Optional opaque continuation cursor bound to `(labeler, value, type, collection)`.

Response (`200 OK`):

- `targets`: Array of `{ "subject": "<did-or-at-uri>", "subjectCid": "<cid>", "latestActivityAt": "<datetime>" }` objects (`subjectCid` omitted when absent). Removed and expired targets are excluded at query time. Unknown labelers or unmatched values return an empty array.
- `cursor`: Present only when another page exists.

Coverage caveats: results reflect only events mirrored into SQLite; relay gaps or incomplete origin backfill can omit targets or leave removed labels active until the missing events are mirrored.

Errors: `InvalidRequest` (`400` or `405`), `InvalidCursor` (`400`), `InternalServerError` (`500`).

### `GET /xrpc/town.aly.labelview.getLabeledAccounts`

Lists distinct accounts labeled by a given issuer DID with an exact label value, ordered by latest activity timestamp (`latestActivityAt`) newest-first by default. Counts labels targeting either the account DID (`did:...`) or its Bluesky profile record (`at://<did>/app.bsky.actor.profile/self`), deduplicated by account DID; labels on other records (such as posts or lists) are excluded. Removals and expirations are resolved per target before combining them, so removing a profile-record label does not cancel a still-active DID label (and vice versa).

Parameters:

- `labeler`: Required issuer DID (`format: did`).
- `value`: Required non-empty exact label value.
- `activeOnly`: Optional boolean (default `false`). When `true`, returns only accounts where the label is currently active (not removed and not expired on at least one of the DID or profile targets). When `false`, returns every account ever labeled with `value` by `labeler`.
- `reverse`: Optional boolean (default `false`). Returns accounts oldest-activity-first instead of newest-activity-first.
- `limit`: Optional integer from `1` to `200`. Default `50`.
- `cursor`: Optional opaque continuation cursor bound to `(labeler, value, activeOnly, reverse)`.

Response (`200 OK`):

- `accounts`: Array of account summary objects containing `did`, `latestActivityAt`, `status` (`"active"`, `"removed"`, or `"expired"`), and optional `expiresAt` (present when an active temporary label has a finite expiration or when a label expired; absent for permanent or removed labels). Unknown labelers or unmatched values return an empty array.
- `cursor`: Present only when another page exists.

Coverage caveats: results are materialized strictly from events stored in SQLite (both relay ingestion and per-labeler origin backfill). If a labeler's origin backfill is incomplete (`getOriginBackfill` status not `quiet`, `historyBasis` not `start`) or the relay mirror has recorded replay gaps (`/healthz` `gapCount > 0`), accounts whose only events fall in the unmirrored window will be omitted, and accounts whose removal or re-application fell in a gap may report stale `status` or `latestActivityAt` until those events are mirrored.

Errors: `InvalidRequest` (`400` or `405`), `InvalidCursor` (`400`), `InternalServerError` (`500`).

### `GET /xrpc/town.aly.labelview.getLabeledRecords`

Lists distinct labeled records for a repository DID across all AT Protocol lexicons (`at://<did>/<collection>/<rkey>`).

Parameters:

- `did`: Required repository DID (`format: did`).
- `collection`: Optional collection NSID filter (`format: nsid`, for example `app.bsky.feed.post` or `app.bsky.graph.list`).
- `includeDeleted`: Optional boolean (default `false`). Includes records confirmed deleted or belonging to inactive repositories.
- `reverse`: Optional boolean (default `false`). Returns records oldest-first instead of newest-first.
- `limit`: Optional integer from `1` to `200`. Default `50`.
- `cursor`: Optional opaque continuation cursor bound to `(did, collection, includeDeleted, reverse)`.

Response (`200 OK`):

- `records`: Array of record locator objects containing `uri`, `did`, `collection`, `rkey`, `latestLabelAt`, and optional `cid`, `createdAt`, and `deleted`. Records appear immediately on label ingest and are enriched asynchronously by Slingshot; once a live `cid` is resolved, only records with a matching generic or CID-pinned label remain listed.
- `cursor`: Present only when another page exists.

Errors: `InvalidRequest` (`400` or `405`), `InvalidCursor` (`400`), `InternalServerError` (`500`).

### `GET /xrpc/town.aly.labelview.getRepoCollections`

Summarizes per-collection counts of labeled records for a repository DID, ordered by collection NSID.

Parameters:

- `did`: Required repository DID (`format: did`).
- `includeDeleted`: Optional boolean (default `false`).

Response (`200 OK`):

- `collections`: Array of `{ "collection": "<nsid>", "count": <int> }` objects.

Errors: `InvalidRequest` (`400` or `405`), `InternalServerError` (`500`).

### `GET /xrpc/town.aly.labelview.getLabelerEvents`

Lists one labeler's label events newest first by full-precision creation timestamp and row ID `(created_key DESC, id DESC)`. Cursors remain stable as newer events arrive. Delisted labelers with stored events remain readable.

Parameters:

- `labeler`: Required DID (`format: did`).
- `limit`: Optional integer from `1` to `200`. Default `50`.
- `cursor`: Optional opaque continuation token bound to the requested `labeler`.

Response (`200 OK`):

- `events`: Array of `labelEvent` objects containing `id`, `upstreamSequence`, `batchPosition`, `labelerDid`, `subjectUri`, `value`, `negated`, `createdAt`, `receivedAt`, and optional `sequence` (absent for origin-backfilled rows), `subjectCid`, `expiresAt`, `signature` (`bytes`), and `rawLabel` (`bytes`, exact original CBOR).
- `cursor`: Present only when another page exists.

Errors: `InvalidRequest` (`400` or `405`), `InvalidCursor` (`400`), `LabelerNotFound` (`404`, returned when the labeler is absent from the registry and has no events on the first page), `InternalServerError` (`500`).

### `GET /xrpc/town.aly.labelview.getOriginBackfill`

Reports per-labeler origin backfill coverage and progress.

Parameters:

- `origin`: Optional DID (`format: did`). Returns a one-element `origins` array for that DID. Cannot be combined with `limit` or `cursor`.
- `limit`: Optional integer from `1` to `200`. Default `50`.
- `cursor`: Optional opaque continuation token bound to `getOriginBackfill`.

Response (`200 OK`):

- `origins`: Array of `originStatus` objects containing `did`, `status`, `cursor`, `historyBasis`, `labelsApplied`, `labelsDuplicated`, `rejectedMessages`, `attempts`, and optional `endpoint`, `endpointSource`, `discoverySource`, `discoveredAt`, `latestSeq`, `earliestSeq`, `lastEventAt`, `lastAttemptAt`, and `lastError`.
- `cursor`: Present only when another page exists in paginated mode.

Errors: `InvalidRequest` (`400` or `405`), `InvalidCursor` (`400`), `OriginNotFound` (`404`), `InternalServerError` (`500`).

### Unknown XRPC methods and non-XRPC routes

- Unknown `/xrpc/{method}` paths return `404` with `{"error":"MethodNotFound","message":"method not found"}`.
- Unknown non-XRPC paths return `404` with `{"error":"not_found"}`.

### `GET /healthz`

Operational non-XRPC health endpoint. Returns `200 OK` when SQLite is readable, `503 Service Unavailable` with `{"error":"storage_unavailable"}` on storage error, and `405 Method Not Allowed` with `{"error":"method_not_allowed"}` on non-read methods.

Response fields (`200 OK`):

- `status`: Always `"ok"`.
- `cursor`: Last applied relay sequence (`0` before the first frame).
- `lastFrameAt`: RFC 3339 timestamp of the last applied or quarantined relay frame. Absent before the first frame.
- `gapCount`: Total rows in `replay_gaps`.
- `quarantineCount`: Total rows in `quarantined_frames`.
- `lastGap`: Latest gap object (`fromSequence`, `toSequence`, `reason`, `detectedAt`). Absent when `gapCount` is `0`.

## Storage and ingest semantics

### SQLite configuration

`store.OpenWithOptions` opens a single serialized connection (`SetMaxOpenConns(1)`), enables `PRAGMA busy_timeout = 5000`, `PRAGMA journal_mode = WAL`, `PRAGMA synchronous = NORMAL`, `PRAGMA temp_store = MEMORY`, `PRAGMA cache_size = -<sqlite-cache-mb*1024>`, `PRAGMA journal_size_limit = 67108864`, `PRAGMA wal_autocheckpoint = 4000`, and `PRAGMA mmap_size = 268435456`, and applies embedded Goose migrations in `internal/store/migrations/`.

Migration 5 interns labeler DIDs into `labeler_ids` and replaces the multi-column canonical text index with a 16-byte SHA-256 `canonical_hash` unique BLOB index. Migration 7 stores `label_events` timestamps (`created_at`, `expires_at`, `received_at`) as compact integer seconds/nanoseconds (plus an empty-by-default sub-nanosecond tail) across both the table and secondary indexes. Setting `-store-raw-cbor=false` and `-store-signatures=false` omits `label_events.raw_cbor` and `label_events.signature` on new writes to reduce database size.

### Relay mirror

- **Relay identity binding.** `BindRelay` locks `relay_state.identity` to the normalized `-relay-url` on first start. Starting against a different relay URL returns `ErrRelayMismatch`.
- **Fresh-database bootstrap.** When `relay_state.cursor` is `0`, `labelview` reads `/_health` from the relay and starts subscribing at `max(0, retention_floor-1, head_seq-bootstrap_events)`.
- **Frame atomicity.** Each `#labels` or `#service` frame updates `relay_state.cursor` and writes its rows, gaps, and declared origins in one SQLite transaction. Replayed sequences (`sequence <= cursor`) are ignored.
- **Replay gaps.** Exclusive sequence intervals `(from_sequence, to_sequence)` are recorded idempotently in `replay_gaps` with reason `PreRetentionHistory` (sequences below `retention_floor` when `retention_floor > 1`), `RetainedButSkipped` (retained sequences skipped by `-bootstrap-events`), or `OutdatedCursor` (relay dropped the requested cursor past retention).
- **Quarantine.** Deterministically invalid relay frames (undecodable label CBOR, `src` mismatch, invalid DID, malformed timestamp or expiry, unknown service operation, non-map service record) are stored verbatim in `quarantined_frames` atomically with the cursor advance so the stream continues.
- **Unknown extension frames.** Relay frames with unknown `op` or `t` values are logged once per connection and ignored.
- **Registry snapshots.** The relay client fetches `/xrpc/community.labeler.sync.getLabelers` every 10 minutes (retrying after 30 seconds on error) and replaces `labelers` atomically. Removed DIDs are tombstoned in `delisted_labelers` so historical `#service` replays cannot resurrect them. Malformed registry entries are isolated in `rejected_registry_entries` while keeping any last-known-good row.
- **Service declarations.** `#service` frames store raw CBOR records verbatim in `service_events` (nil on `delete`). `create` and `update` frames discover non-tombstoned labelers into `labelers` and, when `collection` matches `-backfill-collections`, record backfill origins in `origins`. `service_events` is readable via `store.ListServiceEvents` and is not exposed over HTTP.

### Origin backfill

- **Deduplication.** `label_events` enforces a unique 16-byte `canonical_hash` computed over `(labeler_did, subject_uri, subject_cid, value, negated, created_at, expires_at)`. Labels arriving from both the relay and an origin collapse to one row. Backfilled rows keep `sequence = NULL` and `via = 1`.
- **Batched commits.** Origin stream messages are buffered per worker and committed atomically in one SQLite transaction every 250 frames, 1,000 events, or 250 ms (and before yielding or disconnecting).
- **Signatures.** `labelview` stores label signatures and (when `-store-raw-cbor=true`) raw CBOR bytes verbatim and does not cryptographically verify signatures. Both relay and origin ingest require each label's `src` field to match the carrying stream's DID.
- **Scheduling and fairness.** Eligible origins (all discovered origins, or the first `-backfill-max-origins` in DID order) are dispatched least-recently-attempted first across `-backfill-workers` workers. Quiet streams release after `-backfill-idle` as `quiet` and revisit after `-backfill-revisit`. Active nonstop streams yield after `-backfill-visit` as `active` and resume after older due origins. Failing origins back off exponentially from 30 seconds to 1 hour.
- **Endpoint provenance.** For each origin, the engine resolves the labeler's `AtprotoLabeler` service endpoint (`endpointSource: "didDocument"`). When `-slingshot-url` is configured, both `did:plc` and `did:web` origins are resolved via Slingshot's `GET /xrpc/com.bad-example.identity.resolveService?did=<did>&id=%23atproto_labeler&type=AtprotoLabeler` endpoint. Otherwise, `did:plc` documents are fetched via `-did-resolver` and `did:web` documents via `https://<host>/.well-known/did.json` with `document.id` checked against the DID. Verified endpoints stay cached until the origin enters `backoff`, when the engine re-resolves so migrated labelers recover. If DID resolution fails transiently, the engine falls back to the relay registry hint (`endpointSource: "registry"`), normalizing bare hostnames (such as `mod.bsky.app`) to `https://`. If an authoritative DID document resolves cleanly without an `AtprotoLabeler` service or with a blocked endpoint, the engine does not fall back to the registry hint.

## Outbound network safety policy

All origin connections (`did:web` fetches and `subscribeLabels` WebSockets) pass both URL validation and a dial-time TCP socket control (`controlAddress`), including across up to 5 HTTP redirects:

- Schemes must be `http` or `https` (`ws` or `wss` for WebSockets) with no credentials, query string, or fragment on base endpoints.
- Ports are restricted to `80` and `443`.
- Non-public hostnames (`localhost`, `*.localhost`, `*.local`, `*.internal`, `*.home.arpa`, including trailing-dot FQDNs) and zoned IPv6 literals are rejected before DNS resolution.
- Resolved IP addresses must be global unicast TCP addresses outside blocked ranges: `0.0.0.0/8`, `10.0.0.0/8`, `100.64.0.0/10`, `127.0.0.0/8`, `169.254.0.0/16`, `172.16.0.0/12`, `192.0.0.0/24`, `192.0.2.0/24`, `192.168.0.0/16`, `198.18.0.0/15`, `198.51.100.0/24`, `203.0.113.0/24`, `224.0.0.0/4`, `240.0.0.0/4`, `::/128`, `::1/128`, `::/96`, `::ffff:0:0:0/96`, `64:ff9b::/96`, `64:ff9b:1::/48`, `100::/64`, `2001::/32`, `2001:2::/48`, `2001:db8::/32`, `2002::/16`, `fc00::/7`, `fe80::/10`, and `ff00::/8`, including IPv4-mapped IPv6 forms.
- The operator-configured `-did-resolver` and `-slingshot-url` URLs are not IP-guarded so private PLC directory mirrors and cluster-local Slingshot services work. Resolved labeler endpoints still pass the full outbound guard.

## Operational limits

- One process per SQLite database file. Multi-writer access is unsupported.
- HTTP server timeouts: `ReadHeaderTimeout` is 10 seconds, `ReadTimeout` is 15 seconds, `WriteTimeout` is 30 seconds, `IdleTimeout` is 60 seconds, and graceful shutdown drain is 10 seconds.
- Relay HTTP requests and WebSocket dials time out at 15 seconds. The relay WebSocket read limit is 16 MiB. Relay pings run every 1 minute with a 15-second timeout. Reconnect backoff grows from 1 second to 30 seconds.
- Origin HTTP DID document fetches time out at 15 seconds and cap response bodies at 1 MiB. The origin WebSocket read limit is 16 MiB.
- Event and labeler API page limits cap at `200`. Relay client registry requests use page size `100`.
