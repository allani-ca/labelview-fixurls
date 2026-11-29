# labelview

`labelview` mirrors an AT Protocol community labeler relay into SQLite, backfills older label history directly from each labeler's `com.atproto.label.subscribeLabels` stream, and serves a public read-only XRPC API.

## Build and run locally

Build the pure-Go binary and start it against the default community relay (`https://relay.labeler.community`):

```sh
CGO_ENABLED=0 go build -trimpath -o labelview ./cmd/labelview
./labelview -db labelview.db -addr :8080
```

`labelview` runs embedded SQLite migrations on startup, opens a local database at `labelview.db`, listens on `:8080`, and enables origin backfill by default. To mirror only the relay without connecting directly to labelers, pass `-backfill=false`.

Send `SIGINT` or `SIGTERM` to stop the process. `labelview` stops accepting HTTP requests, drains in-flight HTTP responses for up to 10 seconds, stops the relay consumer and backfill workers, closes the SQLite WAL cleanly, and exits with status `0`.

## Run the OCI container

The container image is built from `scratch` and runs as non-root UID and GID `65532` with `LABELVIEW_DB=/data/labelview.db` and port `8080` exposed. Mount a durable directory owned by `65532:65532` at `/data` before starting the container:

```sh
mkdir -p ./data
chown 65532:65532 ./data
docker run --rm -p 8080:8080 -v "$PWD/data:/data" ghcr.io/<owner>/<repo>:latest
```

See [docs/operations.md](docs/operations.md) for GHCR image tags, volume permissions, monitoring, backups, and failure recovery.

## Check a local build

Run formatting, static analysis, and tests with cgo disabled:

```sh
gofmt -l .
CGO_ENABLED=0 go vet ./...
CGO_ENABLED=0 go test ./...
```

The test suite includes an end-to-end service test in `internal/app`, origin backfill fairness and network-safety tests in `internal/origin`, and Lexicon conformance checks in `internal/httpapi/lexicon_test.go`.

## Repository layout

- `cmd/labelview`: CLI entry point, flags, environment variables, and signal handling.
- `internal/app`: Service wiring (`Run`) and the `relay.Sink` adapter.
- `internal/relay`: Community relay registry pagination, fresh-database bootstrap, WebSocket stream consumer, gap detection, and frame quarantine.
- `internal/origin`: Per-labeler backfill scheduler, DID document resolver (`did:plc` and `did:web`), `subscribeLabels` decoder, and outbound network guard.
- `internal/labelutil`: Shared AT Protocol label validation and full-precision creation-key helpers.
- `internal/store`: Pure-Go SQLite store (`modernc.org/sqlite`) and embedded Goose migrations.
- `internal/httpapi`: Public XRPC handlers under `/xrpc/` and the `/healthz` endpoint.
- `lexicon/town/aly/labelview`: Committed Lexicon JSON schemas for all XRPC methods.
- `Dockerfile` and `.github/workflows/oci.yml`: Static `scratch` OCI image build and GHCR publish workflow.
- `flake.nix` and `nix/`: Nix package, check, dev shell, and formatter definitions.

## Documentation

- [Operations guide](docs/operations.md): Deploy containers, configure volumes, monitor health and backfill coverage, back up SQLite, and recover from errors.
- [Reference](docs/reference.md): Flags, environment variables, XRPC methods, `/healthz` fields, storage semantics, and network safety rules.
