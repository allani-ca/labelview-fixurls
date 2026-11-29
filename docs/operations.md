# Operate labelview

This guide covers deploying `labelview`, preparing storage, monitoring ingest and backfill progress, backing up SQLite, and recovering from stream errors. For complete flag tables and API schemas, see [docs/reference.md](reference.md).

## Deploy from GitHub Container Registry

The workflow in `.github/workflows/oci.yml` builds the image from `Dockerfile` on `ubuntu-latest` (`linux/amd64`) and runs `CGO_ENABLED=0 go test ./...` during the build stage.

Image names follow `ghcr.io/alyraffauf/labelview`, lowercased by `docker/metadata-action`. The workflow pushes images only on these events:

- Pushes to the repository's default branch publish `:latest` and `:sha-<shortsha>`.
- Pushes of Git tags matching `v*` publish `:<tag>` (for example `:v0.1.0`) and `:sha-<shortsha>`.
- Pull requests and pushes to non-default branches build and test the image without pushing to GHCR.

Pin deployments to a release tag or `:sha-<shortsha>` rather than `:latest` if you need repeatable rollbacks.

## Prepare a durable writable volume as UID 65532

The OCI image uses `FROM scratch`, runs as `USER 65532:65532`, sets `LABELVIEW_DB=/data/labelview.db`, and exposes port `8080`. SQLite runs in WAL mode (`PRAGMA journal_mode = WAL`), so the process creates `labelview.db`, `labelview.db-wal`, and `labelview.db-shm` in the same directory.

If `/data` is not writable by UID `65532`, `labelview` fails immediately on startup when opening the database.

1. Create the host directory or persistent volume mount point.
2. Assign ownership to UID `65532` and GID `65532`:

```sh
mkdir -p /srv/labelview/data
chown 65532:65532 /srv/labelview/data
chmod 0750 /srv/labelview/data
```

3. Start the container with `/data` mounted read-write:

```sh
docker run -d \
	--name labelview \
	--restart unless-stopped \
	-p 8080:8080 \
	-v /srv/labelview/data:/data \
	ghcr.io/alyraffauf/labelview:latest
```

In Kubernetes, set `securityContext.fsGroup: 65532` on the pod and `runAsUser: 65532`, `runAsGroup: 65532`, and `runAsNonRoot: true` on the container. Do not mount two replicas against the same SQLite file. `labelview` opens one serialized connection per process and assumes exclusive ownership of the database file.

## Bound backfill rollout and resolver load

Origin backfill is enabled by default (`-backfill=true`, `-backfill-max-origins=0`) and discovers every labeler in the relay registry plus every `create` or `update` service declaration matching `-backfill-collections` (default `app.bsky.labeler.service`). Against `https://relay.labeler.community`, the registry contains about 850 labelers.

To limit outbound traffic during an initial rollout:

- Cap the number of backfilled labelers with `-backfill-max-origins=25` or `LABELVIEW_BACKFILL_MAX_ORIGINS=25`. Extra discovered origins stay recorded with status `deferred` and are never visited until you raise or clear the cap.
- Lower concurrency with `-backfill-workers=4` or `LABELVIEW_BACKFILL_WORKERS=4`.
- Point `-slingshot-url` (`LABELVIEW_SLINGSHOT_URL`) at a Slingshot instance (such as `https://slingshot.microcosm.blue` or a cluster-local Slingshot service) to resolve both `did:plc` and `did:web` labeler endpoints via `com.bad-example.identity.resolveService`, avoiding direct `plc.directory` rate limits.
- Or, without Slingshot, point `-did-resolver` (`LABELVIEW_DID_RESOLVER`) at a PLC directory mirror that serves full DID documents at `/{did}` if the default `https://plc.directory` rate-limits your host.
- Disable origin backfill completely with `-backfill=false` or `LABELVIEW_BACKFILL=false`. Origin discovery still records labelers in SQLite so you can turn backfill on later.

Heavy labelers with millions of historical labels cannot starve quieter labelers. Each worker yields an active stream after `-backfill-visit` (default `2m`), marks that origin `active`, updates its `lastAttemptAt`, and gives older due origins a turn before resuming it.

## Enrich and reindex labeled records

On upgrade, migration 6 generalizes `labeled_posts` into `labeled_records` across every AT Protocol lexicon (`at://<did>/<collection>/<rkey>`), preserving all previously resolved post metadata and immediately making every labeled record queryable with zero lag.

In the background, `recordindex` enriches each record via Slingshot (`-record-resolver`, default `https://slingshot.aly.town`) with up to `-record-workers` (default `8`) concurrent lookups, committing batches (`2 × -record-workers`) in one SQLite transaction. Successful lookups populate `cid`, optional `createdAt` (or a TID-derived sort key when a lexicon omits `createdAt`), and `deleted = 0`. Confirmed missing, deleted, deactivated, or taken-down records/repos are marked `deleted = 1` and revisit after 24 hours. Transient failures preserve previous metadata and retry after 10 minutes. Pass `-record-resolver=""` to run purely on instant SQLite indexing with zero Slingshot record lookups.

To refresh record metadata early, run this command against the deployment database. It prints the number of records queued and exits while the running service processes them:

```sh
docker exec labelview /labelview -db /data/labelview.db -reindex-records
```

To prioritize a single repository, use `-reindex-repo <DID>` in place of `-reindex-records`.

To check progress on a host with SQLite access, run:

```sql
SELECT count(*) AS known_records,
       count(*) FILTER (WHERE cid != '') AS live_records,
       count(*) FILTER (WHERE deleted = 1) AS deleted_records,
       count(*) FILTER (WHERE next_lookup <= unixepoch()) AS due_now
FROM labeled_records;
```

The command keeps existing record metadata available during the refresh. Both label ingestion cursors and stored label history survive reindexing. Historical events that the relay and the originating labeler no longer retain can still be missing.

## Monitor health and backfill coverage

### Check relay ingest health

Poll `GET /healthz` for liveness and ingest progress:

```sh
curl -sS http://localhost:8080/healthz
```

`/healthz` returns HTTP `200` when SQLite is readable and HTTP `503` with `{"error":"storage_unavailable"}` if the store fails. Track these fields:

- `cursor`: Last applied relay sequence. If `cursor` stops advancing while `lastFrameAt` grows stale, inspect logs for relay disconnect warnings or a fatal error.
- `gapCount` and `lastGap`: Count and latest unobserved sequence interval. A fresh database normally records `PreRetentionHistory`, `RetainedButSkipped`, or both once on bootstrap. New `OutdatedCursor` gaps after startup mean `labelview` stayed offline or fell behind longer than the relay's retention window.
- `quarantineCount`: Deterministically malformed relay frames skipped and stored verbatim in `quarantined_frames`. Non-zero values do not halt ingest, but spikes warrant inspecting the stored reasons.

### Check origin backfill coverage

Query `town.aly.labelview.getOriginBackfill` to inspect all origins or one labeler by DID:

```sh
curl -sS "http://localhost:8080/xrpc/town.aly.labelview.getOriginBackfill?limit=50"
curl -sS "http://localhost:8080/xrpc/town.aly.labelview.getOriginBackfill?origin=did:plc:ar7c4by46qjdydhdevvrndac"
```

Use these fields to judge coverage:

- `status`: `pending` (not yet visited), `active` (still streaming when `-backfill-visit` elapsed), `quiet` (caught up and waiting for `-backfill-revisit`), `backoff` (failing with exponential backoff up to 1 hour), or `deferred` (above `-backfill-max-origins`).
- `historyBasis`: `start` means the first observed origin sequence was `1` or lower. `retained` means the origin began streaming at a sequence greater than `1`, so earlier history was compacted or dropped before backfill reached it. `unknown` means no message has been applied yet. Completeness before `earliestSeq` cannot be proven from outside the origin.
- `endpointSource`: `didDocument` means the endpoint came from the labeler's own DID document. `registry` means DID resolution failed transiently and the engine fell back to the relay registry hint.
- `labelsApplied`, `labelsDuplicated`, and `rejectedMessages`: Counts of unique backfilled labels, overlap labels already stored from the relay or earlier replay, and malformed origin messages skipped.
- `attempts` and `lastError`: Consecutive visit failures and the latest error message.

## Back up and restore SQLite

Do not copy `labelview.db` with `cp` while `labelview` is running. In WAL mode, uncheckpointed writes live in `labelview.db-wal`, so a plain file copy can miss recent commits or capture a torn page.

### Take an offline backup

1. Stop `labelview` with `SIGTERM` and wait for exit status `0`. Closing the database checkpoints and removes the WAL files.
2. Copy `labelview.db` (and `labelview.db-wal` plus `labelview.db-shm` if present) to your backup destination.
3. Start `labelview` again. It resumes from its stored relay and origin cursors with no duplicate rows.

### Take an online backup

The `FROM scratch` container has no shell or `sqlite3` binary. Run the SQLite Online Backup API from the host or a sidecar container that mounts `/data` with read-write access as UID `65532`:

```sh
sqlite3 /srv/labelview/data/labelview.db ".backup /srv/labelview/backups/labelview-$(date -u +%Y%m%dT%H%M%SZ).db"
```

### Restore a backup

1. Stop `labelview`.
2. Remove the old `labelview.db`, `labelview.db-wal`, and `labelview.db-shm` files from the data directory.
3. Copy the backup file to `labelview.db` and set ownership to `65532:65532`.
4. Start `labelview`. On restart, it resumes from the cursor stored inside the backup. If the backup is older than the relay's retention window, the relay emits `OutdatedCursor` and `labelview` records the gap while continuing forward.

## Recover from relay and origin failures

### Relay mismatch (`ErrRelayMismatch`)

`labelview` binds each database to its normalized `-relay-url` on first start. Starting against a different relay URL fails immediately and exits with status `1` so sequence numbers never mix across relays. Point `-relay-url` back to the bound relay, or use a new database file for the new relay.

### Fatal relay `FutureCursor` or `ErrInvalidFrame`

If the relay rejects a stored cursor with `FutureCursor` (the stored cursor is ahead of the relay's head, for example after an upstream relay reset) or sends an undecodable frame header (`ErrInvalidFrame`), `labelview` stops the HTTP server and backfill workers and exits with status `1`. Do not blindly restart against the same database if the upstream relay reset its sequence space. Back up the old database for archival, start with a fresh database file, and let origin backfill repopulate history from individual labelers.

### Origin `FutureCursor`, rate limits, and blocked endpoints

Origin backfill failures never stop the relay mirror or HTTP API.

- If an individual origin resets its sequence numbers (`FutureCursor`), returns HTTP errors, or becomes unreachable, that origin enters `backoff` (30 seconds base, doubling up to 1 hour) and logs `lastError` in `getOriginBackfill`.
- If a previously verified `didDocument` endpoint enters `backoff`, the next visit re-resolves the DID document so a labeler that migrated domains recovers automatically.
- If a labeler advertises a private IP, loopback, CGNAT, NAT64, non-public hostname, or port other than `80` or `443`, the outbound guard blocks it and records the reason in `lastError`. This refusal is intentional and cannot be bypassed from CLI flags.
- If a fresh database skips older relay history because of `-bootstrap-events` or relay retention, only labels still retained by each origin's own `subscribeLabels` stream can be recovered by backfill. Labels purged by both the relay and the origin cannot be reconstructed.
