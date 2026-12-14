# Scratch Forum Index

A searchable index of the public [Scratch discussion forums](https://scratch.mit.edu/discuss/):
a polite scraper (categories → topics → posts), Turso (libSQL) storage with a
local SQLite fallback, an in-memory cache of the **latest posts within a 100 MB byte budget (no count cap)**, and a
clean dark website for browsing/searching.

**Zero third-party dependencies** — Python 3.10+ standard library only. That
keeps it tiny enough for Render's free tier (512 MB RAM, 0.1 CPU). Turso is
spoken to over its SQL-over-HTTP pipeline endpoint, so no SDK is needed.

## Run locally

```bash
cd scratch-forum-index
python3 scraper.py sample     # tiny polite test scrape into data/forum-index.db
python3 app.py                # http://localhost:8000
```

No Turso env vars set = local SQLite file at `data/forum-index.db`.

## Scraper

```bash
python3 scraper.py sample                          # categories + 1 category + 3 topics
python3 scraper.py latest                          # refresh newest posts in every category
python3 scraper.py latest --topics 25 --category 7 # one category, more topics
python3 scraper.py backfill                        # full resumable crawl
python3 scraper.py backfill --max-category-pages 2 # partial backfill (testing)
python3 scraper.py reset-cursors                   # forget backfill checkpoints
python3 scraper.py stats
```

- **Latest-first:** topic lists are sorted by last activity; `latest` mode
  refreshes the newest topics per category and each topic's last page.
- **100% of cores until backfill finishes, then 70%:**
  `SCRAPE_CPU_FRACTION` (default 1.0) of all cores run as fetch/parse
  worker **processes** during backfill (every core, honouring CPU
  affinity/cgroup quota), each with enough fetch threads (~4× the
  configured req/s in flight in total) so network waits never idle a
  core and HTML→BBCode parsing escapes the GIL — the machine stays
  saturated until backfill completes. Reindex/latest then drop to
  `SCRAPE_CPU_FRACTION_AFTER_BACKFILL` (default 0.7). All processes/threads share
  ONE cross-process rate limiter, so requests to Scratch never exceed
  `SCRAPE_RPS` (default 50, admin max 100) in total. Single-process
  thread fallback on Render/small CPU (`SCRAPE_CPU_FRACTION=0` in
  render.yaml, or <2 effective cores). Exponential backoff on 429/5xx
  honouring `Retry-After` (a 429 pauses every worker), identifying
  User-Agent. Admin shows cores/processes/threads + measured req/s.
- **Async batched Turso writes:** scraped posts/topics/categories (and
  scrape checkpoints) buffer in memory — deduped by ID — and a
  dedicated flush worker thread drains them every
  `DB_FLUSH_SECONDS` (default **60s**) in 2,000-row
  slices (`DB_FLUSH_SLICE_ROWS`) back-to-back. There is no row cap:
  the only early trigger is the **100MB** buffer byte cap
  (`DB_BUFFER_MAX_BYTES`), which flushes early until back under the
  cap. Writers/fetchers never execute or wait on a
  flush, however slow Turso is; tables flush in parallel, pipelines
  have a per-chunk timeout (`WRITE_PIPELINE_TIMEOUT_SECONDS`, default
  15s) with split/retry, and admin shows live flush progress
  (rows committed/attempted, %, elapsed) plus a progress bar. Pause,
  shutdown/pause drain synchronously; admin **Flush now** and
  phase end queue an async drain. Pipelines are bounded
  by statements/args/estimated bytes (`WRITE_PIPELINE_MAX_BYTES`,
  default 512 KiB, also 100 statements / 12,000 args); a failed pipeline splits and retries smaller,
  committed chunks stay committed, and only failed rows merge back
  for the next flush (checkpoints wait until their rows commit).
  Admin shows buffered counts, last/next flush. A Turso/VPN write
  timeout never crashes the background scrape or lifecycle: failed
  rows stay buffered for the next flush, reads retry with backoff,
  run recording is best-effort, and failed phases resume from
  checkpoints after a short backoff (admin shows retry count).
  The latest-posts cache and read APIs merge buffered rows, so the UI
  sees new posts immediately — only durability lags up to a flush interval,
  and checkpoints never persist ahead of the rows they cover.
- **Concurrent Turso writes:** parsed pages flow through a bounded queue
  (`SCRAPE_QUEUE_SIZE`, default 256 — a RAM bound; backpressure is
  the 100MB buffer byte cap only, never queue-full/row-count) to
  writer threads issuing multi-row upserts (`WRITE_BATCH_ROWS`,
  default 100). Backfill skips BBCode conversion (text only) and
  latest-cache inserts; reindex/latest fill BBCode + cache recent as concurrent libSQL
  pipelines. A global semaphore caps in-flight Turso pipelines at
  `WRITE_CONCURRENCY` across all threads. Local SQLite is single-writer
  and automatically collapses to one writer.
- **C++ hot components (optional):** forum HTML parsing,
  HTML→BBCode/text conversion, in-page dedupe and the latest-posts
  cache index are implemented in dependency-free C++17
  (`cpp/forum_hot.cpp`, loaded via ctypes from `forum_index/cpp_hot.py`).
  Build with `python3 cpp/build.py` (g++/clang++/MSVC), or just start
  the app: `app.py` compiles it in a background thread at startup if
  the binary is missing (Render build/start commands unchanged; the
  site serves immediately on the Python fallback meanwhile, and
  long-lived processes pick the library up once built). If the
  binary is missing or `FORUM_HOT=0`, everything falls back to the
  original Python implementations with identical output (differential
  tests in `tests/test_cpp_hot.py`). Measured locally
  (`python3 cpp/bench.py`): ~9-10x faster topic-page parsing,
  ~9x topic lists, ~4x cache insert, ~2.7x cache fill. Generic row
  dedupe stays a Python dict (serialising rows into C++ is slower);
  C++ dedupe runs where data is already native.
- **Pagination:** Scratch serves **20 posts per topic page** (25
  topics per category page) and no page-size query parameter is known
  to work (investigated 2026-12-13), so 20 is the largest safe value —
  guessing a parameter the server ignores would skip pages and lose
  posts. `Scraper.probe_posts_per_page(topic_id, expected_posts)`
  verifies candidate parameters (`per_page`, `posts_per_page`,
  `page_size`, `limit`, `count`) through the rate limiter and only
  reports one that really returns >20 posts. Raising
  `SCRAPE_POSTS_PER_PAGE` + `SCRAPE_PAGE_SIZE_PARAM` afterwards also
  invalidates existing `topic_page` cursors (20-per-page units).
- **HTTP:** bounded shared keepalive connection pool per process
  (`SCRAPE_HTTP_CONNECTIONS`, default 128) — threads check connections
  out/in, TLS handshakes are paid once per pooled connection, stale
  pooled connections retry transparently, redirects follow hop by hop
  through the rate limiter. `Accept-Encoding: gzip, deflate` always,
  plus `br` if brotli is installed and `zstd` on Python 3.14+ (never
  required dependencies). HTTP/2 is deliberately not implemented:
  stdlib has no HTTP/2 client and hand-rolling HPACK/flow control is
  heavy/risky; persistent HTTP/1.1 + compression gets the practical
  win. `python3 cpp/bench_http.py` benchmarks pool vs fresh
  connections locally.
- **Prefetch pipeline:** a producer thread keeps fetch+parse jobs
  ahead of the consumer in a bounded result queue
  (`SCRAPE_PREFETCH_PAGES`, default 512), so workers never idle
  while writes/checkpoints run; backfill also prefetches the next
  topic-list page while the current page's topics scrape.
  Submission pauses ONLY when the DB write buffer nears its 100MB
  byte cap (requesting an async drain) — never on write-queue-full
  or row count; RAM stays bounded on Render free.
- **Resumable:** backfill checkpoints category-page and topic-page cursors in
  the `scrape_state` table after every page. Kill it any time; re-running
  continues where it stopped.
- **Dedupe:** everything upserts by primary key (category/topic/post ID).
- **RAM-safe:** at most ~2x workers pages in flight plus a bounded write
  queue of parsed pages; checkpoints advance only after the writes they
  cover succeed, and topic cursors track the contiguous completed page
  prefix so out-of-order completion cannot skip pages.

### How big is a full backfill?

Measured from the live forum index (2026-12-13): **39 categories,
752,542 topics, 8,160,969 posts**. Because most topics are short, a full
crawl is roughly **0.9–1.1 million page requests** (topic lists + at least one
page per topic). At 5 req/s that's **~50–60 hours** of crawling; at 10 req/s,
half that. Parallel workers/writers do not change that maths — the request
rate is the ceiling — they just make sure fetch+parse+Turso-write latency
never leaves the allowed rate unused (the old single-threaded loop lost
time on every Turso round-trip).

### Split: Render site-only + local scraper binary

Render runs **site only** (`SITE_ONLY=1`, `SCRAPE_MODE=off`,
`SCRAPE_ON_START=0` in render.yaml): UI/search/admin read
Turso + JSONPad, 100MB latest-posts cache for searches, count
endpoints from Turso counter/JSONPad pull (read-only, never
writes JSONPad). Scraping on Render free looped re-enumerating
category 7 and flapped 503, so it is disabled there.

Local scraper writes Turso secondaries + JSONPad, 100% CPU:

    python3 scraper.py            # lifecycle (default)
    python3 scraper.py backfill   # or latest / stats

Single binary, .env embedded as defaults, no external files:

    # Windows
    py -m pip install pyinstaller
    py build_scraper.py
    dist\scratch-forum-scraper.exe
    # Linux
    python3 -m pip install pyinstaller
    python3 build_scraper.py
    ./dist/scratch-forum-scraper

Real environment variables override embedded defaults.
Frozen entry points call `multiprocessing.freeze_support()` and
intercept spawn/resource-tracker helper argv before argparse
(`--multiprocessing-fork tracker_fd=...`); if worker processes die
on startup the scraper falls back to single-process fetch threads
instead of crash-looping. Frozen Windows defaults to that
single-process fallback unless `SCRAPE_PROCESSES` > 1 is set.

Scraper UI (`python3 scraper_ui.py`, localhost:8010, no auth --
local only): runs the scraper in-process with site-admin parity
(posts/pps, categories + checkpoints, buffer/flush progress, cache,
proxies, HTTP/CPU, Turso rollover, recent runs, state, errors,
logs) and live controls: start/stop/restart per mode, flush now,
recount, cache refresh, reset cursors (confirm), and live edit of
req/s, workers, threads/process, queue, write concurrency, HTTP
connections, prefetch, flush seconds/slice/buffer cap, reindex
interval and proxies. Processes/CPU fraction apply on restart.

Proxies: set `PROXY_URLS=http://user:pass@host:port,...` (~100
entries, comma/semicolon separated) in .env; keyless public proxies (allorigins raw, codetabs quest, cors.lol, proxy.cors.dev) + direct rotate by default locally (`PUBLIC_PROXIES=1`, set 0 to disable) before building the
binary / docker compose; rotation per request, per-proxy health
+ exponential backoff, stats in scraper UI. Empty = direct.

Docker (site + scraper + UI):
    docker compose up --build
    site http://localhost:8000  scraper UI http://localhost:8010
    # or: docker build -t sfi-site . && docker run -p 8000:8000 --env-file .env sfi-site
    #     docker build -f Dockerfile.scraper -t sfi-scraper . && docker run -p 8010:8010 --env-file .env sfi-scraper
`/api/posts-per-second` = real new unique posts/sec only
(enumeration/duplicates = 0).

### Scraper lifecycle (default, keeps running)

On first deploy/start (`SCRAPE_MODE=backfill`, the render.yaml default;
`lifecycle` is the same) the app automatically starts the **full
backfill** in a background thread and keeps it running continuously.
Checkpoints in `scrape_state` mean a restart, Render sleep/wake or crash
**resumes** where it left off, and a watchdog thread restarts the
lifecycle if it ever dies. When every category cursor is `done`, it
waits `REINDEX_INTERVAL_MINUTES` (default 30), then **reindexes from
the newest end** (first topic-list page of every category + newest post
page of recently-active topics) to pick up new topics/posts, waits, and
loops forever. Admin (`/admin`) shows phase, backfill progress
(categories done/total, %), next reindex time and cycle count, with
start/stop lifecycle and reindex-now controls. `SCRAPE_MODE=latest`
only refreshes latest; `SCRAPE_MODE=off` disables auto-scraping.

### Cache/database only — never live Scratch in the UI

Every page and API response is served from the in-memory latest-posts
cache or the Turso/SQLite database. Nothing in the request path fetches
Scratch. An ID that has not been scraped yet returns
`404 {"indexed": false, "error": "…not indexed yet…"}` and the UI says
so; it appears once the scraper reaches it. (Outbound "original" links
are just links.)

Storage: post text + indexes for 8.16M posts may exceed Turso's free 5 GB
depending on average post length. Watch usage in the Turso dashboard; if it
fills up, index fewer categories or trim stored body text.

## Latest-posts cache (100 MB, no count cap)

On startup the app loads the newest posts from the DB into memory until
the byte budget fills: `CACHE_MB` (default **100 MB**). There is **no
post-count cap** — as many latest posts as fit in 100 MB are kept
(bodies truncated to `CACHE_BODY_CHARS`, default 2,000 chars; each post
is charged its string bytes plus a per-post overhead allowance, so the
estimate tracks real RAM). The home feed and `/api/latest` are served
from the cache first; freshly scraped posts are merged in and
the oldest evicted first when over budget. Full text always stays in
the database. RAM guard: Render free has 512 MB total — 100 MB cache +
<=64 MB write buffer + interpreter leaves comfortable headroom, and
`CACHE_MB` is clamped to 256 max. Admin/public stats show cached post
count and cache MB / budget MB.

## Search

Search always covers **cache + write buffer + the entire DB**, merged
and deduped newest-first, so pagination (`limit`/`offset`) is
consistent and older DB-only posts are never hidden behind a full
cache page. Keyword semantics (one definition in
`forum_index/searching.py`, shared by cache, buffer and DB): a query
of words matches posts where **every word is a prefix of a word** in
the body, BBCode, author or topic title — `platfor` finds
"platformer", `coyote time` finds both words anywhere, but mid-word
`form` does not match "platformer". Queries with other punctuation
(`[scratchblocks]`, a URL) keep literal substring matching.

Token queries run on an **FTS5 full-text index** (`posts_fts` over
body/BBCode/author, `topics_fts` over title/author; external-content
+ `detail='none'`, so only a compact inverted index is stored, and
triggers keep it updated on every upsert/flush). It is created and
backfilled once, idempotently, at startup; if FTS5 is unavailable on
the database (e.g. a Turso/libSQL build without it) creation fails
softly, the triggers are dropped, and search falls back to the old
`LIKE` scan — slower, never broken. `/api/stats` reports
`search_fts` so the live mode is visible. A rare-term search that
took ~4.4s live with `LIKE` over ~35k posts is an index lookup with
FTS5; very common terms still materialise their match set to sort
newest-first, so they are the slowest FTS case (still far under the
old rare-term scan).

## Website (React + Vite, HeroUI + shadcn-style, Tailwind)

Production frontend in `frontend/` — dark, responsive, mobile-first,
**no login** for the public site. Homepage hero search + public stats cards +
tabs (**Latest / Trending topics / Categories / Stats**), keyword search
(posts/topics, author/category filters), **forum ID lookup**
(topic/post/category ID), opening sidebar (collapsible rail on desktop,
drawer on mobile; native selects so dropdowns never overlay the page).
Pages: `/`, `/search`, `/categories`, `/category/{id}`, `/topic/{id}`,
`/post/{id}`, `/stats`. The password-protected `/admin` panel is **not
linked anywhere in the public UI** — direct URL only.

**BBCode:** the scraper stores each post's BBCode source (`posts.body_bbcode`,
converted back from the rendered forum HTML: b/i/u/s, url, img, quote,
code, scratchblocks, lists, color, size, alignment, spoiler) alongside plain
`body_text`. The UI renders BBCode safely (allow-list renderer, no raw HTML
injection, http/https URLs only) in topic/post/search views, with a
**BBCode/Rendered toggle** for the raw source. Existing rows gain BBCode as
the scraper re-visits them; the column is added by an idempotent migration
on startup (live Turso included).

```bash
cd frontend && npm install && npm run build   # -> frontend/dist
cd .. && python3 app.py                        # serves dist + API on :8000
# dev: npm run dev  (Vite proxies /api to localhost:8000)
```

`app.py` serves `frontend/dist` when present (SPA fallback for client
routes); the old stdlib UI remains at `/classic`. Alternatively deploy
`frontend/dist` as a Render **Static Site** and set `VITE_API_BASE` to the
API service URL at build time (API sends CORS headers).

| Route | What |
|---|---|
| `/api/latest`, `/api/search`, `/api/topics`, `/api/trending`, `/api/categories`, `/api/stats` | Public JSON (search supports `q`, `author`, `category`, `limit`, `offset`) |
| `/api/posts-count` (alias `/api/posts`), `/api/posts-per-second` | Plain text only, just the number: live posts total (all-accounts DB count + buffered unflushed posts not already in DB), and indexed posts/sec (live-total delta over a rolling 60s window, never 0 while scraping) — for phone notifications/widgets |
| `/api/topic/{id}`, `/api/post/{id}`, `/api/category/{id}` | Direct ID lookup (404 + Scratch URL if not indexed) |
| `/health` | UptimeRobot ping target |
| `POST /api/admin/login` | Admin login (password from `ADMIN_PASSWORD` env only) → HMAC session token |
| `/api/admin/stats`, `/api/admin/config`, `/api/admin/scraper`, `/api/admin/cache/refresh` | Admin-only: all stats, change req/s, start latest/backfill, pause, cache/DB stats |
| `POST /admin/scrape` | Legacy trigger (header `X-Scrape-Token`, needs `SCRAPE_TOKEN` env) |

### Admin panel

`/admin` — log in with the password set in the **`ADMIN_PASSWORD`**
environment variable (never commit it; `.env.example` only has a placeholder).
Change scraper req/s live, start latest/backfill, pause, view DB/cache/scraper
stats and recent runs. Sessions are HMAC-signed tokens (12h), stored in
sessionStorage; login attempts are rate-limited.

## Turso setup (free, no credit card)

1. Sign up at <https://turso.tech> (GitHub login works, no card for free tier).
2. Create a database (dashboard or CLI: `turso db create scratch-forum-index`).
3. Get the URL: `turso db show scratch-forum-index --url`
   (looks like `libsql://scratch-forum-index-<org>.turso.io`).
4. Create a token: `turso db tokens create scratch-forum-index`.
5. Set env vars wherever the app/scraper runs:

```bash
export TURSO_DATABASE_URL="libsql://scratch-forum-index-<org>.turso.io"
export TURSO_AUTH_TOKEN="<token>"
python3 scraper.py latest   # now writes to Turso; schema auto-created
python3 app.py              # website reads from Turso
```

Never commit the token. `.env.example` lists every variable.

#### Multiple Turso accounts (rollover)

Only when **`TURSO_ROLLOVER=1`**: the primary
`TURSO_DATABASE_URL`/`TURSO_AUTH_TOKEN` account is used first, and on a
quota/limit error (storage, rows read/written, requests, 429, or a 403
limit message) reads **and** writes switch to the next account, the
schema is created there, the failed operation retries there, and
buffered rows are never lost. The active account + switch reason
persist across restarts (local state file next to `DATABASE_PATH`,
plus a marker in the active DB) and show in `/admin`. With rollover
off (default), secondaries are ignored completely.

```bash
TURSO_ROLLOVER=1
# Semicolon-separated alternating URL/token pairs:
SECONDARY_TURSO_ACCOUNTS="turso://second-<org>.turso.io;<token>;turso://third-<org>.turso.io;<token>"
```

A bad/mismatched pair (e.g. Turso HTTP 404 `auth role not found` =
token issued for a different database) is marked unusable for 1h,
skipped, and the next account is tried -- at startup, on reads and
on writes; malformed/duplicate/swapped pairs in
`SECONDARY_TURSO_ACCOUNTS` are dropped/swapped with a warning.
`TURSO_SECONDARIES_ONLY=1` with no valid secondary pairs falls back
to the primary with a loud warning (check for an empty
`SECONDARY_TURSO_ACCOUNTS` in `.env`). If every account is bad the
scraper UI stays up showing the error instead of crash-looping.

Data is **not** migrated between accounts: after a switch, reads serve
the new account and the scraper refills it (checkpoints buffered at
switch time carry over). Accounts are used in order and never switch
back automatically.

**Posts indexed** is the sum of `SELECT COUNT(*) FROM posts` across
**all** accounts (primary + secondaries when `TURSO_ROLLOVER=1`,
primary only otherwise), refreshed in the background every
`POSTS_COUNT_REFRESH_SECONDS` (default 15). Homepage, stats and admin
serve the cached total; admin also lists per-account post rows. If an
account fails to count, its last good count is kept and the total is
marked stale instead of dropping.

## Deploy on Render free + UptimeRobot

1. Push this folder to a GitHub repo.
2. Render → **New → Web Service** → connect the repo.
   - Runtime: Python 3
   - Build command: `cd frontend && npm install && npm run build && cd .. && python3 cpp/build.py` (compiles the C++ hot components so `cache_index: cpp` in prod; dashboard build command must match render.yaml)
   - Start command: `python3 app.py`  (serves frontend/dist + API)
   - Instance: **Free**
   - (Or use the included `render.yaml` blueprint.)
3. Environment variables on Render:
   - `TURSO_DATABASE_URL`, `TURSO_AUTH_TOKEN` (from above)
   - `SCRAPE_MODE=backfill` — first run: full backfill, keep running, resume after restart, then wait+reindex loop
   - `REINDEX_INTERVAL_MINUTES=30` — wait between incremental rechecks
   - `SCRAPE_RPS=50`, `SCRAPE_WORKERS=32` (fetch-latency bound), `WRITE_CONCURRENCY=4`, `DB_FLUSH_SECONDS=60`, `SCRAPE_CPU_FRACTION=0`, `SCRAPE_CPU_FRACTION_AFTER_BACKFILL=0` (single-process on 0.1 CPU)
   - `SCRAPE_TOKEN=<random secret>` — only if you want `POST /admin/scrape`
   - `ADMIN_PASSWORD=<your admin password>` — for the `/admin` panel (env only)
4. **UptimeRobot** (free): add an HTTP monitor for
   `https://<your-service>.onrender.com/health` every 5 minutes. This stops
   Render free from sleeping after 15 idle minutes, which also keeps the
   in-memory cache warm and the auto-scrape timer running.

Notes: Render free has no persistent disk, which is exactly why data lives in
Turso and the cache rebuilds from Turso on every boot. One free service
running 24/7 fits inside Render's 750 free hours/month.

## Configuration

See `.env.example`. Highlights: `PORT`, `HOST`, `DATABASE_PATH`,
`TURSO_DATABASE_URL`, `TURSO_AUTH_TOKEN`, `TURSO_ROLLOVER`
(default 0; 1 enables multi-account rollover), `SECONDARY_TURSO_ACCOUNTS`
(semicolon URL/token pairs, only used when rollover is on), `CACHE_MB` (default 100, byte budget only — no post-count cap),
`CACHE_BODY_CHARS`, `SCRAPE_RPS` (default 50, admin max 100, total across workers; old persisted admin values ignored via version bump),
`SCRAPE_CPU_FRACTION` (default 1.0, backfill),
`SCRAPE_CPU_FRACTION_AFTER_BACKFILL` (default 0.7), `SCRAPE_PROCESSES`,
`SCRAPE_THREADS_PER_PROCESS`, `SCRAPE_WORKERS`, `WRITE_CONCURRENCY`
(default 12), `WRITE_BATCH_ROWS`, `WRITE_PIPELINE_TIMEOUT_SECONDS`,
`DB_FLUSH_SECONDS` (default 60), `DB_BUFFER_MAX_BYTES`
(default 100000000, the only early-flush cap),
`DB_FLUSH_SLICE_ROWS`, `WRITE_PIPELINE_MAX_BYTES`,
`SCRAPE_QUEUE_SIZE`, `SCRAPE_POSTS_PER_PAGE` (default 20, see
Pagination), `SCRAPE_PAGE_SIZE_PARAM`, `SCRAPE_HTTP_CONNECTIONS`
(default 128), `SCRAPE_PREFETCH_PAGES` (default 512; 0 = auto), `FORUM_HOT`
(0 disables the C++ components), `FORUM_HOT_LIB`, `SCRAPE_ON_START`,
`SCRAPE_INTERVAL_MINUTES`, `SCRAPE_MODE`, `SCRAPE_LIFECYCLE`,
`REINDEX_INTERVAL_MINUTES`, `REINDEX_TOPICS_PER_CATEGORY`,
`STATS_CACHE_SECONDS`, `POSTS_COUNT_REFRESH_SECONDS` (default 15),
`SCRAPE_TOKEN`, `SCRAPER_USER_AGENT`, `ADMIN_PASSWORD`.

## Layout

```
app.py                  website entry point (+ optional auto-scrape)
scraper.py              scraper CLI
forum_index/
  config.py             env configuration
  db.py                 Turso HTTP client + SQLite fallback, schema, queries
  parser.py             forum HTML parsers + HTML->BBCode conversion
  bbcode.py             safe BBCode->HTML renderer (classic UI)
  scraper.py            parallel fetch + concurrent-write crawler
  cache.py              latest-posts cache, 100 MB byte budget, no count cap
  searching.py          shared keyword-search semantics (token-prefix)
  web.py                dark UI + JSON API (stdlib http.server)
frontend/               React+Vite+HeroUI/shadcn-style+Tailwind website (dist served by app.py)
tests/                  parser/db/cache + concurrency unit tests
data/forum-index.db     local SQLite (created on first run, gitignored)
```

## Tests

```bash
python3 -m unittest discover -s tests -v
```

Unofficial project. Only public forum pages are indexed, at a polite rate,
with links back to the original posts.

## Parallel secondary Turso writes
With `TURSO_ROLLOVER=1`, `TURSO_SECONDARIES_ONLY=1` and
`TURSO_PARALLEL_SECONDARIES=1` (default) and more than one
secondary configured, flush slices split across **all secondaries
simultaneously** — the primary is never used. Posts hash by post
id (`id % n_secondaries`, so the same post always lands on the
same account and dedupe stays consistent); topics, categories,
scrape checkpoints and the posts counter replicate to every
secondary so joins/search/checkpoints work on each shard. Reads
and search query every secondary in parallel and merge + dedupe
by id, including pre-sharding data that lives on one account.
A quota/limit error marks that secondary limited (skipped for
1h), its post rows redistribute to the next available secondary,
and nothing is lost; the per-category counter total is unchanged
by splitting and restores as the max same-epoch copy across
shards. Admin stats show `parallel_secondaries`,
`available_accounts` and `limited_accounts`.

## JSONPad counter (Turso authoritative)
One JSONPad item (`JSONPAD_LIST`/`JSONPAD_ITEM`, default
`posts-counter`/`posts-counter`, `x-api-token: JSONPAD_TOKEN`)
holds `{total, by_category, epoch, updated}`. It is pulled at
startup (only raises the local total, same epoch) and updated
every `JSONPAD_SYNC_SECONDS` (default 120s = 720 writes/day —
mind JSONPad plan rate limits/trial caps; a 429 just leaves an
error in stats and retries next interval). First update creates
the list/item if missing. The authoritative per-category total
persists in Turso `scrape_state` (`posts_counter_v1`, same
`POSTS_COUNTER_EPOCH`) on every flush and is restored on startup
over the `POSTS_COUNT_BASELINE` seed, so a redeploy keeps the
live total even if JSONPad is down or unconfigured. No periodic
COUNT(*)/MAX(id) reads; admin manual recount: POST `/api/admin/recount`.
