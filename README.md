# labelview

A lightweight mini-AppView for [AT Protocol](https://atproto.com) labels.

`labelview` mirrors live label events from the community labeler relay, backfills historical streams directly from individual labelers beyond the relay's retention window, indexes labeled posts via [Slingshot](https://slingshot.microcosm.blue), and serves a public read-only XRPC API over a single pure-Go SQLite database.

## Features

- **Live relay mirroring:** Consumes `community.labeler.sync.subscribeLabelers` and `community.labeler.sync.getLabelers` with durable cursors, explicit replay-gap accounting, and malformed-frame quarantine.
- **Network-wide origin backfill:** Discovers labelers from both the relay registry and `#service` declarations, resolves `AtprotoLabeler` endpoints via Slingshot or DID documents (`did:plc` / `did:web`), and drains each labeler's `com.atproto.label.subscribeLabels` stream with fair scheduling and strict outbound SSRF guards.
- **Reverse lookups ("backlinks" for labels):** Query all label applications and negations targeting any record AT-URI (such as a post) or account DID (including its `app.bsky.actor.profile/self` record) across every indexed labeler, and list an author's labeled posts ordered by post creation time.
- **Compact, single-file SQLite storage:** Pure-Go (`CGO_ENABLED=0`) SQLite in WAL mode with interned labeler IDs, 16-byte canonical deduplication hashes across relay and origin ingest, optional raw CBOR retention (`-store-raw-cbor=false`), and automatic Goose migrations.

## XRPC API

All query methods live under `/xrpc/` in the `town.aly.labelview` namespace (Lexicons in [`lexicon/town/aly/labelview/`](lexicon/town/aly/labelview/)), accept `GET` / `HEAD` / `OPTIONS`, and return `Access-Control-Allow-Origin: *` and `Cache-Control: no-store`.

| Endpoint                                         | Description                                                                                                |
| ------------------------------------------------ | ---------------------------------------------------------------------------------------------------------- |
| `GET /xrpc/town.aly.labelview.getSubjectEvents`  | Reverse lookup: all label events (newest first) for a post/record AT-URI or account DID (+ profile record) |
| `GET /xrpc/town.aly.labelview.getLabeledPosts`   | List distinct labeled posts for an author DID ordered by post creation time                                |
| `GET /xrpc/town.aly.labelview.getLabelerEvents`  | Paginated label event history for one labeler DID (newest first)                                           |
| `GET /xrpc/town.aly.labelview.getLabelers`       | Paginated directory of mirrored labelers in ascending DID order                                            |
| `GET /xrpc/town.aly.labelview.getLabeler`        | Registry metadata for a single labeler DID                                                                 |
| `GET /xrpc/town.aly.labelview.getOriginBackfill` | Per-labeler origin backfill status, coverage, and provenance                                               |
| `GET /healthz`                                   | Operational health, relay cursor, replay gaps, and quarantine counts                                       |

### Example queries

Find every label (and negation) attached to a specific post:

```sh
curl -sS "http://localhost:8080/xrpc/town.aly.labelview.getSubjectEvents?subject=at://did:plc:ewvi7nxzyoun6zhxrhs64oiz/app.bsky.feed.post/3k2yihcrp6f2c"
```

Find every label targeting an account DID (and its `app.bsky.actor.profile/self` record):

```sh
curl -sS "http://localhost:8080/xrpc/town.aly.labelview.getSubjectEvents?subject=did:plc:ewvi7nxzyoun6zhxrhs64oiz"
```

List an author's labeled posts newest-first:

```sh
curl -sS "http://localhost:8080/xrpc/town.aly.labelview.getLabeledPosts?author=did:plc:ewvi7nxzyoun6zhxrhs64oiz&limit=25"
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
  -post-resolver https://slingshot.microcosm.blue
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
  -e LABELVIEW_POST_RESOLVER=https://slingshot.microcosm.blue \
  ghcr.io/alyraffauf/labelview:latest
```

To reduce disk usage when verbatim label CBOR archival is not required, set `-store-raw-cbor=false` (`LABELVIEW_STORE_RAW_CBOR=false`).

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

- [Operations guide](docs/operations.md) — container deployment, volume permissions, backfill rollout tuning, post reindexing, backups, and failure recovery.
- [Reference](docs/reference.md) — complete CLI flags, environment variables, XRPC schemas, storage semantics, and outbound network safety policy.

## Credits

- [Community Labeler Relay](https://github.com/skywatch-bsky/labeler-relay) (`https://relay.labeler.community`) by Skywatch and AT Protocol community contributors for aggregating, discovering, and rebroadcasting decentralized labeler streams.
- [Microcosm](https://microcosm.blue) and [Slingshot](https://slingshot.microcosm.blue) for `blue.microcosm.repo.getRecordByUri` and `com.bad-example.identity.resolveService`, making fast labeled-post and labeler-service resolution practical without hammering upstream PDSes or PLC directories.
- Built on the [AT Protocol](https://atproto.com) ecosystem, [`indigo`](https://github.com/bluesky-social/indigo), [`modernc.org/sqlite`](https://gitlab.com/cznic/sqlite), [`coder/websocket`](https://github.com/coder/websocket), [`fxamacker/cbor`](https://github.com/fxamacker/cbor), [`pressly/goose`](https://github.com/pressly/goose), and [`pgregory.net/rapid`](https://github.com/flyingmutant/rapid).

## License

MIT — see [LICENSE.md](LICENSE.md).
