"""Configuration from environment variables. No secrets in code."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _load_dotenv() -> None:
    """Load local .env (gitignored) if present. Real environment
    (Render dashboard) always wins: setdefault only. Secrets live
    only in .env locally / Render env in production, never in git."""
    for candidate in (Path.cwd() / ".env",
                      Path(__file__).resolve().parent.parent / ".env"):
        try:
            lines = candidate.read_text().splitlines()
        except OSError:
            continue
        for line in lines:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, value = line.partition("=")
            key = key.strip()
            value = value.strip().strip('"').strip("'")
            if key:
                os.environ.setdefault(key, value)
        break


_load_dotenv()


def _int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, "") or default)
    except ValueError:
        return default


def _float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, "") or default)
    except ValueError:
        return default


def parse_secondary_turso_accounts(
        raw: str | None) -> list[tuple[str, str]]:
    """Parse SECONDARY_TURSO_ACCOUNTS.

    Format is semicolon-separated alternating URL/token pairs:
    ``turso://host;token;turso://host2;token2``. Whitespace around
    every part is trimmed. Empty/incomplete trailing pairs are
    ignored rather than crashing startup on a typo."""
    parts = [part.strip() for part in str(raw or "").split(";")]
    accounts: list[tuple[str, str]] = []
    for i in range(0, len(parts) - 1, 2):
        url, token = parts[i], parts[i + 1]
        if url and token:
            accounts.append((url, token))
    return accounts


@dataclass
class Config:
    host: str = os.environ.get("HOST", "0.0.0.0")
    port: int = _int("PORT", 8000)

    # Turso / libSQL. If both are set, Turso is used; otherwise local SQLite.
    turso_url: str = os.environ.get("TURSO_DATABASE_URL", "").strip()
    turso_token: str = os.environ.get("TURSO_AUTH_TOKEN", "").strip()
    # Optional multi-account rollover, ONLY when TURSO_ROLLOVER=1.
    # The primary account above is always first; secondaries are
    # semicolon-separated alternating URL/token pairs:
    # SECONDARY_TURSO_ACCOUNTS=turso://host;token;turso://host2;token2
    # On a quota/limit error reads+writes switch to the next account
    # (schema created there) and stay there. Rollover off (default)
    # ignores SECONDARY_TURSO_ACCOUNTS completely.
    turso_rollover: bool = os.environ.get(
        "TURSO_ROLLOVER", "").strip() == "1"
    secondary_turso_accounts: str = os.environ.get(
        "SECONDARY_TURSO_ACCOUNTS", "")
    # Local record of the active account index/reason so a restart
    # resumes on the rolled-over account instead of the exhausted
    # primary. Default: next to DATABASE_PATH. A marker is also
    # written into the active Turso DB itself (scrape_state), which
    # covers hosts with no persistent disk.
    turso_rollover_state_path: str = os.environ.get(
        "TURSO_ROLLOVER_STATE_PATH", "").strip()
    database_path: str = os.environ.get("DATABASE_PATH", "data/forum-index.db")

    # Latest-posts in-memory cache: limited ONLY by a byte budget
    # (CACHE_MB, default 100 MB) — no post-count cap; as many of the
    # newest posts as fit are kept, oldest evicted first. RAM guard:
    # Render free has 512 MB total; 100 MB cache (estimated incl.
    # per-post overhead) + <=64 MB write buffer + interpreter fits.
    # Clamped 1..256 MB so a typo cannot OOM the free tier.
    cache_mb: float = max(1.0, min(_float("CACHE_MB", 100.0), 256.0))
    cache_body_chars: int = _int("CACHE_BODY_CHARS", 2_000)

    # Scraper rate: clamped to 0.2..100 requests/second (default 50)
    # TOTAL across all fetch workers (one shared rate limiter, see
    # scraper.RateLimiter). Admin-persisted values from before this
    # default raise are ignored (admin_rps_version bump in web.py).
    scrape_rps: float = max(0.2, min(_float("SCRAPE_RPS", 50.0), 100.0))
    # Parallel fetch workers. They overlap network/parse/write latency;
    # they do NOT raise the request rate above SCRAPE_RPS. 32 workers
    # (mostly network-waiting threads) keep 50 req/s fed at ~0.6s page
    # latency on the 512 MB / 0.1 CPU Render free tier.
    scrape_workers: int = max(1, min(_int("SCRAPE_WORKERS", 32), 128))
    # CPU budget for fetch+parse during BACKFILL: spawn this fraction
    # of all cores as worker PROCESSES (default 1.0 = every core; each
    # process runs many fetch threads so network waits never idle its
    # core, and HTML->BBCode parsing escapes the GIL). Once backfill
    # completes, reindex/latest drop to the after-backfill fraction
    # below (default 0.7) so the website gets headroom again.
    # 0 = single-process threads only (Render free / small CPU
    # fallback, see render.yaml). Effective cores honour CPU affinity
    # + cgroup quota, so a 0.1-CPU container falls back automatically
    # even if the host has many cores.
    scrape_cpu_fraction: float = max(
        0.0, min(_float("SCRAPE_CPU_FRACTION", 1.0), 1.0))
    scrape_cpu_fraction_after_backfill: float = max(
        0.0, min(_float("SCRAPE_CPU_FRACTION_AFTER_BACKFILL", 0.7), 1.0))
    # Explicit worker-process count override; 0 = auto from
    # SCRAPE_CPU_FRACTION. 1 forces the single-process fallback.
    scrape_processes: int = max(0, min(_int("SCRAPE_PROCESSES", 0), 256))
    # Fetch threads inside each worker process; 0 = auto (enough
    # in-flight fetches to saturate every core at the configured
    # req/s: ~4x req/s total, min 128 during full-CPU backfill,
    # clamped 6..64 each) so page latency never starves a core.
    scrape_threads_per_process: int = max(
        0, min(_int("SCRAPE_THREADS_PER_PROCESS", 0), 64))
    # Concurrent Turso write pipelines (libSQL supports concurrent
    # writes). A global semaphore in db.Database caps in-flight Turso
    # pipelines at this number no matter how many writer threads run.
    # Local SQLite is single-writer, so it effectively uses 1.
    write_concurrency: int = max(1, min(_int("WRITE_CONCURRENCY", 12), 32))
    # Rows per multi-row upsert statement (100 posts x 10 cols =
    # 1,000 bind params, safely under SQLite/libSQL limits).
    write_batch_rows: int = max(1, min(_int("WRITE_BATCH_ROWS", 100), 100))
    # Estimated-byte cap per Turso pipeline (also capped at 100
    # statements / 12,000 bind args in db.py). 512 KiB keeps a
    # pipeline to roughly 400-1,200 posts (body-size dependent);
    # failed pipelines split in half and retry smaller, committed
    # chunks are never re-sent, and flushing is async so a split
    # retry never stalls fetchers.
    write_pipeline_max_bytes: int = max(
        16_384, min(_int("WRITE_PIPELINE_MAX_BYTES", 524_288), 2_097_152))
    # Per-pipeline HTTP timeout. A hung/slow Turso pipeline must fail
    # fast, split and retry smaller -- at 30s one bad chunk held the
    # flush (and, via backpressure, the fetchers) hostage.
    write_pipeline_timeout_seconds: float = max(
        2.0, min(_float("WRITE_PIPELINE_TIMEOUT_SECONDS", 15.0), 60.0))
    # Bounded fetch->write queue (256 pages). This is a RAM bound,
    # not the scrape backpressure gate: prefetch submission pauses
    # only near the 100MB DB buffer byte cap (see scraper), and the
    # 512-page prefetch window keeps fetchers running while the
    # coordinator waits for writer room.
    scrape_queue_size: int = max(4, min(_int("SCRAPE_QUEUE_SIZE", 256), 1024))
    # Posts per topic page. Scratch serves 20 and no page-size query
    # parameter is known to work (investigated 2026-12-13: 20 posts /
    # 25 topics per page, no documented per_page-style parameter), so
    # 20 is the largest SAFE value. Only raise this together with
    # SCRAPE_PAGE_SIZE_PARAM after Scraper.probe_posts_per_page()
    # proves a parameter returns more posts -- and note existing
    # topic_page cursors are in 20-per-page units.
    scrape_posts_per_page: int = max(
        1, min(_int("SCRAPE_POSTS_PER_PAGE", 20), 200))
    scrape_page_size_param: str = os.environ.get(
        "SCRAPE_PAGE_SIZE_PARAM", "").strip()
    # Bounded shared HTTP connection pool per fetcher/process:
    # persistent keepalive connections are reused across threads, so
    # TLS handshakes are paid once per pooled connection, not once
    # per fetch thread. Pool exhaustion waits instead of opening
    # unbounded connections.
    scrape_http_connections: int = max(
        1, min(_int("SCRAPE_HTTP_CONNECTIONS", 128), 512))
    # Prefetch pipeline window: fetch+parse jobs kept ahead of the
    # consumer so workers never idle while writes/checkpoints run.
    # Explicit 512-page default (0 = auto ~2x worker capacity).
    # Submission pauses ONLY when the DB write buffer nears its
    # 100MB byte cap -- never merely because the write queue is
    # full (RAM backpressure is byte-based, not row/queue based).
    scrape_prefetch_pages: int = max(
        0, min(_int("SCRAPE_PREFETCH_PAGES", 512), 4096))
    # Scraped categories/topics/posts (and scrape_state checkpoints) are
    # buffered in memory and flushed to Turso/SQLite every
    # DB_FLUSH_SECONDS (default 60 seconds) instead of writing
    # every page as it arrives. The latest-posts cache still updates
    # immediately, so the UI sees new posts at once. 0 = write
    # through immediately. There is NO row cap: the only early-flush
    # trigger is the 100MB buffer byte cap below. Flush also happens
    # on pause/shutdown, at the end of a scrape run, and via the
    # admin panel's async Flush now button.
    db_flush_seconds: float = max(
        0.0, min(_float("DB_FLUSH_SECONDS", 60.0), 3600.0))
    db_buffer_max_bytes: int = max(
        1_048_576, min(_int("DB_BUFFER_MAX_BYTES", 100_000_000),
                       536_870_912))
    # Rows per async flush slice. Flushing runs on a dedicated worker
    # thread (never in a writer/fetcher): a timer/cap/admin drain
    # writes 2,000-row slices back-to-back until done (cap drains
    # stop once back under the byte cap). A slice that fails/times
    # out merges only its failed rows back and retries after a short
    # backoff instead of waiting another interval.
    db_flush_slice_rows: int = max(
        50, min(_int("DB_FLUSH_SLICE_ROWS", 2000), 20_000))
    scrape_interval_minutes: int = _int("SCRAPE_INTERVAL_MINUTES", 0)
    # Lifecycle: backfill everything -> wait -> incremental reindex from
    # the newest end (new topics/posts) -> wait -> loop forever.
    lifecycle_enabled: bool = os.environ.get(
        "SCRAPE_LIFECYCLE", "").lower() in ("1", "true", "yes")
    # SCRAPE_MODE: lifecycle (default) = backfill all on first run, keep
    # running, resume from checkpoints after restart/sleep, then
    # wait+reindex loop. backfill = same first-run behaviour.
    # latest = only periodic latest. off = no auto scrape.
    scrape_mode: str = os.environ.get(
        "SCRAPE_MODE", "lifecycle").strip().lower() or "lifecycle"
    reindex_interval_minutes: int = max(
        1, _int("REINDEX_INTERVAL_MINUTES", 0) or scrape_interval_minutes or 30)
    reindex_topics_per_category: int = max(
        1, min(_int("REINDEX_TOPICS_PER_CATEGORY", 25), 100))
    # Public/admin stats + categories are served from a short in-memory
    # TTL cache so page loads never wait on a burst of Turso queries.
    stats_cache_seconds: int = max(0, min(_int("STATS_CACHE_SECONDS", 3600), 86400))
    # "Posts indexed" is NOT the active account's count: a background
    # thread sums SELECT COUNT(*) FROM posts across ALL Turso accounts
    # (primary + secondaries when TURSO_ROLLOVER=1, primary only
    # otherwise) every POSTS_COUNT_REFRESH_SECONDS (default 15) and
    # stats/admin/homepage serve the cached total. 0 disables the
    # background thread (count then refreshes on first stats call).
    posts_count_refresh_seconds: float = max(
        0.0, min(_float("POSTS_COUNT_REFRESH_SECONDS", 0.0), 86400.0))
    # Seed only: a restored Turso scrape_state counter (same epoch)
    # always wins over this baseline, including baseline 0, so a
    # redeploy restores the live total instead of restarting at 0.
    # Set a baseline only to seed a brand-new counter epoch.
    posts_count_baseline: int = max(0, _int("POSTS_COUNT_BASELINE", 0))
    posts_counter_epoch: str = os.environ.get(
        "POSTS_COUNTER_EPOCH", "").strip()
    turso_secondaries_only: bool = os.environ.get(
        "TURSO_SECONDARIES_ONLY", "1").lower() in ("1", "true", "yes")
    # Parallel secondary writes: when rollover + secondaries-only
    # and >1 secondary, flush slices split across ALL secondaries
    # simultaneously (posts hashed by id, topics/categories/state
    # replicated, reads/search merged). Never the primary.
    turso_parallel_secondaries: bool = os.environ.get(
        "TURSO_PARALLEL_SECONDARIES", "1").lower() in (
            "1", "true", "yes")
    # CounterAPI (counterapi.dev v2) external persistent counter.
    # Defaults are the user's workspace/counter (private repo);
    # COUNTERAPI_* env vars override. Token via env only here.
    counterapi_namespace: str = os.environ.get(
        "COUNTERAPI_NAMESPACE", "krxzys-team-6533").strip()
    counterapi_counter: str = os.environ.get(
        "COUNTERAPI_COUNTER", "posts-6533").strip()
    # CounterAPI is READ-ONLY here (startup pull only, never writes:
    # v2 has no absolute-set, /reset zeroes and /up adds 1, so it
    # cannot hold the ~1M total -- see db.py). This interval is kept
    # for stats/back-compat; no periodic CounterAPI requests are made.
    # The authoritative total persists in Turso scrape_state.
    counterapi_sync_seconds: float = max(
        10.0, min(_float("COUNTERAPI_SYNC_SECONDS", 120.0), 86400.0))
    counterapi_token: str = os.environ.get(
        "COUNTERAPI_TOKEN", "ut_9GCVHMbAzbwJB6hrjpi1un16x1DvgeGCbJNQyiwR").strip()
    scrape_on_start: bool = os.environ.get("SCRAPE_ON_START", "").lower() in ("1", "true", "yes")
    # Optional shared secret for POST /admin/scrape. Unset = endpoint disabled.
    scrape_token: str = os.environ.get("SCRAPE_TOKEN", "").strip()
    # Admin panel password (env only, never in code/README). Unset = admin disabled.
    admin_password: str = os.environ.get("ADMIN_PASSWORD", "")
    admin_session_secret: str = os.environ.get("ADMIN_SESSION_SECRET", "").strip()
    user_agent: str = os.environ.get(
        "SCRAPER_USER_AGENT",
        "ScratchForumIndex/1.0 (+https://scratch.mit.edu/discuss/; polite indexer)",
    )

    @property
    def using_turso(self) -> bool:
        return bool(self.turso_url and self.turso_token)

    @property
    def turso_accounts(self) -> list[tuple[str, str]]:
        """All Turso accounts in rollover order (primary first).

        Secondaries are included ONLY when TURSO_ROLLOVER=1; with
        rollover off they are ignored completely."""
        if not self.using_turso:
            return []
        secondaries = parse_secondary_turso_accounts(
            self.secondary_turso_accounts) \
            if self.turso_rollover else []
        if self.turso_secondaries_only and secondaries:
            # Never use primary (quota-blocked); cycle secondaries.
            return secondaries
        return [(self.turso_url, self.turso_token)] + secondaries

    @property
    def cache_max_bytes(self) -> int:
        return int(self.cache_mb * 1_000_000)


CONFIG = Config()
