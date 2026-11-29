# labelview

A lightweight mini-AppView for [AT Protocol](https://atproto.com) labels.

`labelview` mirrors live label events from the community labeler relay, backfills historical streams directly from individual labelers beyond the relay's retention window, indexes labeled records across **every** AT Protocol lexicon with zero lag (enriched asynchronously via [Slingshot](https://slingshot.microcosm.blue)), and serves a public read-only XRPC API over a single pure-Go SQLite database.

## Features

- **Live relay mirroring:** Consumes `community.labeler.sync.subscribeLabelers` and `community.labeler.sync.getLabelers` with durable cursors, explicit replay-gap accounting, and malformed-frame quarantine.
- **Network-wide origin backfill:** Discovers labelers from both the relay registry and `#service` declarations, resolves `AtprotoLabeler` endpoints via Slingshot or DID documents (`did:plc` / `did:web`), and drains each labeler's `com.atproto.label.subscribeLabels` stream with fair scheduling and strict outbound SSRF guards.
- **Constellation-style reverse lookups across all lexicons:** Query all label applications and negations targeting any record AT-URI or account DID (`getSubjectEvents`, with repeatable `labeler` filters and `reverse` order), discover labeled collections for a repository (`getRepoCollections`), and list every labeled record owned by a repository across posts, lists, feeds, starter packs, profiles, and third-party lexicons (`getLabeledRecords`) with zero ingest lag.
- **Compact, single-file SQLite storage:** Pure-Go (`CGO_ENABLED=0`) SQLite in WAL mode with interned labeler IDs, 16-byte canonical deduplication hashes across relay and origin ingest, optional raw CBOR retention (`-store-raw-cbor=false`), and automatic Goose migrations.

## XRPC API

All query methods live under `/xrpc/` in the `town.aly.labelview` namespace (Lexicons in [`lexicon/town/aly/labelview/`](lexicon/town/aly/labelview/)), accept `GET` / `HEAD` / `OPTIONS`, return `Access-Control-Allow-Origin: *`, coalesce identical concurrent in-flight requests, and emit short public `Cache-Control` headers for edge caching (`no-store` on `/healthz` and error responses).

| Endpoint                                          | Description                                                                                                                   |
| ------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| `GET /xrpc/town.aly.labelview.getSubjectEvents`   | Reverse lookup: all label events for a record AT-URI or account DID (+ profile record), with optional `labeler` & `reverse`   |
| `GET /xrpc/town.aly.labelview.getLabelTargets`    | List active targets (accounts and/or records across any collection) for an issuer `labeler` DID and exact `value`             |
| `GET /xrpc/town.aly.labelview.getLabeledAccounts` | List distinct accounts labeled by an issuer `labeler` DID with an exact `value` (optional `activeOnly` & `reverse`)           |
| `GET /xrpc/town.aly.labelview.getLabeledRecords`  | List distinct labeled records for a repository `did` (optional `collection`, `includeDeleted`, `reverse`) across all lexicons |
| `GET /xrpc/town.aly.labelview.getRepoCollections` | Summarize per-collection labeled record counts for a repository `did` (optional `includeDeleted`)                             |
| `GET /xrpc/town.aly.labelview.getLabelerEvents`   | Paginated label event history for one labeler DID (newest first)                                                              |
| `GET /xrpc/town.aly.labelview.getLabelerValues`   | Distinct label values emitted by a labeler DID with counts and first/latest activity timestamps                               |
| `GET /xrpc/town.aly.labelview.getLabelers`        | Paginated directory of mirrored labelers in ascending DID order                                                               |
| `GET /xrpc/town.aly.labelview.getLabeler`         | Registry metadata for a single labeler DID                                                                                    |
| `GET /xrpc/town.aly.labelview.getOriginBackfill`  | Per-labeler origin backfill status, coverage, and provenance                                                                  |
| `GET /`                                           | Built-in SolidJS dashboard visualizing live backfill coverage, top labelers, label values, and quick lookups                  |
| `GET /stats`                                      | Lightweight JSON summary of mirrored label totals, backfill status breakdown, active origins, and top labelers/values         |
| `GET /healthz`                                    | Operational health, relay cursor, replay gaps, and quarantine counts                                                          |

### Example queries

Find every label (and negation) attached to a specific post, list, or any other AT-URI:

```sh
curl -sS "http://localhost:8080/xrpc/town.aly.labelview.getSubjectEvents?subject=at://did:plc:ewvi7nxzyoun6zhxrhs64oiz/app.bsky.feed.post/3k2yihcrp6f2c"
```

Find labels targeting an account DID (and its `app.bsky.actor.profile/self` record), optionally filtered to specific labelers:

```sh
curl -sS "http://localhost:8080/xrpc/town.aly.labelview.getSubjectEvents?subject=did:plc:ewvi7nxzyoun6zhxrhs64oiz&labeler=did:plc:ar7c4by46qjdydhdevvrndac"
```

Discover which collections have labeled records for a repository:

```sh
curl -sS "http://localhost:8080/xrpc/town.aly.labelview.getRepoCollections?did=did:plc:ewvi7nxzyoun6zhxrhs64oiz"
```

List labeled records for a repository across all collections (or filter by `collection`):

```sh
curl -sS "http://localhost:8080/xrpc/town.aly.labelview.getLabeledRecords?did=did:plc:ewvi7nxzyoun6zhxrhs64oiz&limit=25"
curl -sS "http://localhost:8080/xrpc/town.aly.labelview.getLabeledRecords?did=did:plc:ewvi7nxzyoun6zhxrhs64oiz&collection=app.bsky.graph.list"
```

List distinct accounts labeled by a specific labeler with an exact label value (ever labeled by default, or currently active only):

```sh
curl -sS "http://localhost:8080/xrpc/town.aly.labelview.getLabeledAccounts?labeler=did:plc:ar7c4by46qjdydhdevvrndac&value=spam&limit=25"
curl -sS "http://localhost:8080/xrpc/town.aly.labelview.getLabeledAccounts?labeler=did:plc:ar7c4by46qjdydhdevvrndac&value=spam&activeOnly=true"
```

Inspect origin backfill progress:

```sh
curl -sS "http://localhost:8080/xrpc/town.aly.labelview.getOriginBackfill?limit=50"
```

## Quickstart

### Run with Nix

```sh
nix run github:alyraffauf/labelview -- -db ./labelview.db -addr :8080
```

### Build and run with Go

Requires Go 1.27+. No C compiler is needed (`CGO_ENABLED=0`).

```sh
CGO_ENABLED=0 go build -o labelview ./cmd/labelview
./labelview \
  -db ./labelview.db \
  -addr :8080 \
  -slingshot-url https://slingshot.microcosm.blue \
  -record-resolver https://slingshot.microcosm.blue
```

### Run the OCI container

Prebuilt `linux/amd64` images are published to GitHub Container Registry (`ghcr.io/alyraffauf/labelview`). The `FROM scratch` image runs as UID/GID `65532` and defaults `LABELVIEW_DB` to `/data/labelview.db`:

```sh
mkdir -p ./data
chown 65532:65532 ./data
docker run -d \
  --name labelview \
  --restart unless-stopped \
  -p 8080:8080 \
  -v "$PWD/data:/data" \
  -e LABELVIEW_SLINGSHOT_URL=https://slingshot.microcosm.blue \
  -e LABELVIEW_RECORD_RESOLVER=https://slingshot.microcosm.blue \
  ghcr.io/alyraffauf/labelview:latest
```

To reduce disk usage when verbatim label CBOR and cryptographic signature archival are not required, set `-store-raw-cbor=false -store-signatures=false` (`LABELVIEW_STORE_RAW_CBOR=false`, `LABELVIEW_STORE_SIGNATURES=false`).

## Testing

`labelview` uses Lexicon schema validation, model-based property tests ([`rapid`](https://pkg.go.dev/pgregory.net/rapid)), and native Go fuzzing alongside integration tests:

```sh
CGO_ENABLED=0 go vet ./...
CGO_ENABLED=0 go test ./...
CGO_ENABLED=0 go test ./internal/origin -run=^$ -fuzz=FuzzDecodeOriginFrame -fuzztime=10s
```

With Nix:

```sh
nix fmt
nix flake check
```

## Documentation

- [Operations guide](docs/operations.md) — container deployment, volume permissions, backfill rollout tuning, record reindexing, backups, and failure recovery.
- [Reference](docs/reference.md) — complete CLI flags, environment variables, XRPC schemas, storage semantics, and outbound network safety policy.

## Credits

- [Community Labeler Relay](https://github.com/skywatch-bsky/labeler-relay) (`https://relay.labeler.community`) by Skywatch and AT Protocol community contributors for aggregating, discovering, and rebroadcasting decentralized labeler streams.
- [Microcosm](https://microcosm.blue) — [Slingshot](https://slingshot.microcosm.blue) for `blue.microcosm.repo.getRecordByUri` and `com.bad-example.identity.resolveService`, and [Constellation](https://constellation.microcosm.blue) for inspiring the lexicon-agnostic backlinks and record-locator API design.
- Built on the [AT Protocol](https://atproto.com) ecosystem, [`indigo`](https://github.com/bluesky-social/indigo), [`modernc.org/sqlite`](https://gitlab.com/cznic/sqlite), [`coder/websocket`](https://github.com/coder/websocket), [`fxamacker/cbor`](https://github.com/fxamacker/cbor), [`pressly/goose`](https://github.com/pressly/goose), and [`pgregory.net/rapid`](https://github.com/flyingmutant/rapid).

## License

MIT — see [LICENSE.md](LICENSE.md).
