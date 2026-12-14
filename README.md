# Scratch Forum Index (C++)

Entirely C++ (`src/main.cpp`, single binary). `main.py` is only a startup
launcher that `exec`s the binary — no logic in Python.

Runs on Render (Docker), scrapes the Scratch forums at up to
**100 req/s** (`SCRAPE_RPS`), stores **one SQLite file per category**
(`<category-id>.db`, BBCode preserved), and pushes the DBs to
**Backblaze B2** every `B2_SYNC_SECONDS` (default 300s), pulling them
back on startup so a fresh Render instance resumes.

Speed: `-O3 -march=x86-64-v3 -flto`, AVX2 substring scan in the parser,
thread-local libcurl handles (keepalive, gzip, HTTP/2), 48 workers,
token-bucket rate limiter, batched SQLite transactions (WAL).

Proxies rotate per request with per-proxy cooldown and retry on a
different route: Geonix free proxies (auto-fetched, `GEONIX_PROXIES=1`),
cors.lol (`CORS_LOL_API_KEY`), manual `PROXY_URLS` (comma-separated,
http/https/socks5). Direct is the fallback; a direct 401/403/429/521
triggers a global backoff cooldown.

## APIs

- `GET /api/posts-count` — plain-text total posts indexed
- `GET /api/posts-per-second` — plain-text real new posts/s (30s window)
- `GET /api/posts` — alias of posts-count
- `GET /health` — JSON: posts, pps, req/s, queue, category/page, phase,
  proxies, B2 status, uptime

## Render env cleanup

Delete **all** old env vars (Turso, CounterAPI, JSONPad, site-only,
cache, admin, scrape lifecycle, etc.). Keep/set only:

| Key | Value |
|---|---|
| `SCRAPE_RPS` | `100` |
| `WORKERS` | `48` |
| `DB_DIR` | `/tmp/db` |
| `B2_BUCKET` | `scratch-indexer` |
| `B2_ENDPOINT` | `https://s3.us-east-005.backblazeb2.com` (scheme optional — a bare host is normalized to `https://<host>`) |
| `B2_REGION` | `us-east-005` |
| `B2_SYNC_SECONDS` | `60` |
| `B2_RETRIES` | `4` (transient B2 failures: no response / 429 / 5xx, re-signed each attempt) |
| `GEONIX_PROXIES` | `1` |
| `GEONIX_LIMIT` | `100` |
| `B2_KEY_ID` | *(secret, dashboard only)* |
| `B2_APPLICATION_KEY` | *(secret, dashboard only)* |
| `CORS_LOL_API_KEY` | *(secret, optional)* |

`render.yaml` declares the non-secret ones; the three secrets are
`sync: false` and must be set in the Render dashboard. Keys are never
hardcoded or committed. In Backblaze, create an application key
restricted to the `scratch-indexer` bucket (read + write).

Render service: Docker runtime, health check path `/health`.
`PORT` is provided by Render automatically.

## B2 layout

- `<category-id>.db` — one SQLite DB per category (snapshot via the
  SQLite backup API, so uploads are consistent while scraping)
- `manifest.json` — total + per-category post counts (startup pull list)
- `counter.txt` — plain-text total

## Run locally

```sh
docker build -t scratch-forum-index .
docker run -p 10000:10000 -e B2_KEY_ID=... -e B2_APPLICATION_KEY=... \
  scratch-forum-index
# or native:
g++ -O3 -march=x86-64-v3 -flto -std=c++17 -o indexer src/main.cpp \
  -lcurl -lsqlite3 -lssl -lcrypto -lpthread
PORT=10000 ./indexer
```
