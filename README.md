# Scratch Forum Index (C++)

A C++ forum indexer for `scratch.mit.edu/discuss`. It runs on Render
(Docker), scrapes topics through Cloudflare WARP, stores one SQLite
database, and snapshots it to Backblaze B2 (or any S3-compatible store).

`main.py` is only a launcher that `exec`s the binary. All logic is C++.

## Layout

```
src/common/   types, config, stats, utilities
src/net/      rate limiter, proxy pool, HTTP, WARP, B2/S3
src/store/    SQLite schema, prepared statements, batch inserts
src/scrape/   parser, queue, topic scraper, category producer
src/api/      HTTP API and /health
src/main.cpp  startup and wiring only
```

The Docker build compiles every `src/**/*.cpp` with `-Isrc`, `-O3`,
`-march=x86-64-v3` and LTO.

## Throughput

The code targets **200 requests/s** (`SCRAPE_RPS`) and **1500+ posts/s**
on a box with enough CPU. On Render Free the container is pinned at
about **0.15 CPU**, so the real ceiling is CPU, not the rate limiter.
The hot path is built around that limit:

- metadata-only storage by default (`STORE_BODIES=0`); HTML/BBCode/text
  are opt-in
- AVX2 substring scan in the parser
- prepared statement cache, `SQLITE_STATIC` binds, WAL, batch inserts
- per-topic done markers, so finished topics are not fetched again
- last-page-first reindex; a topic with no new posts costs one request
- category reply counts prioritize large topics
- bounded queue (`QUEUE_GATE=4000`) with condition-variable wakeup
- WARP round-robin across tunnels, direct sampled 1/20
- optional hedging (`HEDGE_MS`, default off because CPU is the limit)

## Data and B2

One SQLite file: `<DB_DIR>/all.sqlite`. Every `B2_SYNC_SECONDS` (default
300) the service snapshots it with the SQLite backup API and uploads:

- `db/all.sqlite` — consistent snapshot
- `manifest.json` — counts and the snapshot key

On startup it downloads `manifest.json` and the snapshot before the
scrapers start. If B2 returns `403 Class B download cap is exceeded`,
restore is skipped and the service starts empty; use a new bucket or an
S3-compatible store such as Cloudflare R2. `S3_*` env aliases are
supported.

## API

- `GET /health` — JSON: posts, topics, pps, req/s, queue, workers,
  phase, WARP, B2, parser and fetch counters
- `GET /api/posts-count` — `{"count":N}`
- `GET /api/posts-per-second` — `{"posts_per_second":...,"requests_per_second":...}`
- `GET /api/stats` — same as `/health`

## Env

| Key | Default | Notes |
|---|---|---|
| `PORT` | `10000` | Render sets it |
| `DB_DIR` | `/tmp/db` | SQLite directory |
| `SCRAPE_RPS` | `200` | limiter ceiling |
| `WORKERS` | `32` | scraper threads |
| `SCRAPE` | `1` | `0` = API only |
| `STORE_BODIES` | `0` | store post text/HTML |
| `STORE_HTML` | `0` | store raw post HTML |
| `STORE_BBCODE` | `0` | reserved |
| `STORE_TITLE` | `0` | store topic title per post |
| `SQLITE_SYNC_OFF` | `0` | `1` = faster, less durable |
| `QUEUE_GATE` | `4000` | max queued topics |
| `REINDEX_SECONDS` | `60` | reindex cycle |
| `REINDEX_PAGES` | `1` | pages scanned per reindexed topic |
| `REINDEX_TOPICS_PER_CATEGORY` | `25` | topics per category per cycle |
| `DIRECT_SAMPLE` | `1` | sample direct 1/20 |
| `HEDGE_MS` | `0` | hedge delay; 0 = off |
| `WARP` | `1` | Cloudflare WARP via wireproxy |
| `WARP_TUNNELS` | `1` | parallel WARP tunnels |
| `WARP_ROTATE_FAILS` | `30` | failures before rotation |
| `WARP_MIN_ROTATE_S` | `60` | minimum spacing between registrations |
| `PROXIES` | `0` | free-proxy pool off |
| `B2_BUCKET` | `scratch-indexer` | |
| `B2_ENDPOINT` | `https://s3.us-east-005.backblazeb2.com` | scheme optional |
| `B2_REGION` | `us-east-005` | |
| `B2_KEY_ID` | — | secret |
| `B2_APPLICATION_KEY` | — | secret |
| `B2_SYNC_SECONDS` | `300` | snapshot interval |
| `B2_RETRIES` | `4` | transient retries |
| `B2_UNSIGNED_PAYLOAD` | `0` | S3 unsigned payload |

`render.yaml` declares the non-secret values. Set `B2_KEY_ID` and
`B2_APPLICATION_KEY` in the Render dashboard only.

## Build and run

```sh
docker build -t scratch-forum-index .
docker run -p 10000:10000 -e B2_KEY_ID=... -e B2_APPLICATION_KEY=... \
  scratch-forum-index
```

Native build (Debian/Ubuntu):

```sh
g++ -O3 -march=x86-64-v3 -flto -std=c++17 -Isrc -o indexer \
  $(find src -name '*.cpp') -lcurl -lsqlite3 -lssl -lcrypto -lpthread
PORT=10000 ./indexer
```

WARP uses the pinned `wgcf` and `wireproxy` binaries copied into the
image. `wireproxy` is userspace WireGuard, so no TUN device or
`NET_ADMIN` is needed on Render.
