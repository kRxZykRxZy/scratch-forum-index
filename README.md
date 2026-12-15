# Scratch Forum Index (C++)

Entirely C++ (`src/main.cpp`, single binary). `main.py` is only a startup
launcher that `exec`s the binary — no logic in Python.

Runs on Render (Docker), scrapes the Scratch forums with a configurable
request ceiling (`SCRAPE_RPS`, currently tested at 120 req/s), and stores
**one SQLite file per category** (`<category-id>.db`, plain text + BBCode).
Category DB snapshots are uploaded to **Backblaze B2** every
`B2_SYNC_SECONDS` (default 300s).

**Startup is metadata-only:** it downloads the small `manifest.json` and
`counter.txt`, never the category `.db` files. Each fresh Render instance
rebuilds its local SQLite databases by enumerating and scraping Scratch.
The previous B2 counter is reported separately; it is not misrepresented as
the number of posts currently present in the empty local DB. This avoids
large B2 restore downloads and keeps the new instance below Render's 2 GB
temporary-storage ceiling during startup.

Speed: `-O3 -march=x86-64-v3 -flto`, AVX2 substring scan in the parser,
thread-local libcurl handles (keepalive, gzip, HTTP/1.1), 36 workers
(capped at 40), 4 parallel category producers, adaptive
rate limiter (`SCRAPE_RPS` is the ceiling; it starts at 12/s, grows on
success and backs off on timeouts/blocks — blasting 100/s from one IP
got ~95% timeouts), batched SQLite transactions (WAL).

Scratch fetches go through **Cloudflare WARP** by default (`WARP=1`):
`wgcf` registers a free, unauthenticated device in-container and
generates a WireGuard profile, `wireproxy` (userspace WireGuard — no
TUN/root/`NET_ADMIN`) exposes it as SOCKS5 on `127.0.0.1:1080`, and the
tunnel is verified with `cdn-cgi/trace` (`warp=on`) before use. Direct
is the fallback route (hedge/retry, and while WARP rotates). On
recurring timeouts/limits (`WARP_ROTATE_FAILS`, default 12 consecutive
failures) the manager disconnects, deletes the registration,
re-registers a fresh device and reconnects on a **new egress IP**,
spacing registrations by `WARP_MIN_ROTATE_S` (default 60s) so the reg
API is not hammered. `/health` exposes `warp`, `warp_ip`,
`warp_rotations`, `warp_fail_streak`, `warp_ok/fail`, `rps_effective`.

Proxies are health-ranked by live latency (EWMA): candidates from
ProxyScrape, Proxifly, Proxmint, maximilianfeix, Geonode, monosans and
TheSpeedX lists are health-checked against Scratch (only 200s kept,
fastest first, `GEONIX_PROXIES=1`, pool size `GEONIX_LIMIT`), then
ranked continuously — slow (>5s average) and dead proxies are dropped,
each worker sticks to its fastest proxy, and a fetch that has not
answered within `HEDGE_MS` (default 1200) is hedged on a second route,
first 200 wins. Short timeouts (2s connect / 6s total via proxy) keep
dead routes from holding workers. cors.lol (`CORS_LOL_API_KEY`) and
manual `PROXY_URLS` join the same pool; direct is sampled 1/20.

B2 uploads are always direct (never via `https_proxy`), retry transient
failures with re-signing, and log the real curl error. Permanent B2 4xx
upload failures disable further sync attempts for that process instead of
retrying every category. Snapshots are skipped when there is not enough
free temporary-volume space for a full SQLite copy plus 256 MiB headroom.
Raw HTML is parsed but no longer duplicated into the DB; text and BBCode
remain stored. SQLite WAL checkpoints are configured to limit WAL growth.
`/health` exposes `b2_last_ok_ago_s`, `b2_last_error`, and the previous
B2 counter as `b2_previous_total`.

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
| `SCRAPE_RPS` | `120` (initial higher-throughput test ceiling) |
| `WORKERS` | `36` (hard-capped at 40 in code) |
| `DB_DIR` | `/tmp/db` |
| `B2_BUCKET` | `scratch-indexer` |
| `B2_ENDPOINT` | `https://s3.us-east-005.backblazeb2.com` (scheme optional — a bare host is normalized to `https://<host>`) |
| `B2_REGION` | `us-east-005` |
| `B2_SYNC_SECONDS` | `300` (full category snapshots every 5 minutes) |
| `B2_RETRIES` | `4` (transient B2 failures: no response / 429 / 5xx, re-signed each attempt) |
| `WARP` | `1` (unauthenticated WARP WireGuard route; direct fallback) |
| `PROXIES` | `0` (free-proxy pool off) |
| `GEONIX_LIMIT` | `200` |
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
- `manifest.json` — total + per-category post counts (startup metadata only)
- `counter.txt` — plain-text previous total (health/diagnostics only)
- Startup never downloads `<category-id>.db`; those are upload-only backups.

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
