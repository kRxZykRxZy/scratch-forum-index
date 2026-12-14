"""Database layer: Turso (libSQL over HTTP) or local SQLite fallback.

Turso is spoken to via its SQL-over-HTTP pipeline endpoint
(POST /v2/pipeline) using only the standard library, so the app has
zero third-party dependencies and stays tiny on Render's free tier
(512 MB RAM / 0.1 CPU).

Concurrent writes: libSQL/Turso accepts concurrent write transactions,
so batch upserts are sent as several pipelines in parallel. A global
semaphore (WRITE_CONCURRENCY, default 4) caps in-flight pipelines no
matter how many scraper writer threads submit work, which keeps RAM
and Turso load bounded. Upserts are multi-row INSERT ... ON CONFLICT
statements (WRITE_BATCH_ROWS rows each), so a 20-post page is ONE
statement in ONE pipeline instead of 20 statements. Local SQLite is
single-writer and stays serialised behind a lock.

Pipelines are bounded by statement count, total bind args AND
estimated bytes (WRITE_PIPELINE_MAX_BYTES, default 512 KiB; also
100 statements / 12,000 args). A failed pipeline is split in half
and retried (bounded depth, plus backoff retries for a lone
statement), chunks that commit stay committed, and only the rows
in failed chunks merge back into the buffer for the next flush --
so larger pipelines are safe: a size-related timeout drills down
to pieces that commit, on the async flush thread only.

Write buffering: scraped categories/topics/posts and scrape_state
checkpoints are buffered in memory (deduped by ID, last scrape wins)
and flushed by a DEDICATED async worker thread every
DB_FLUSH_SECONDS (default 60 seconds), in 2,000-row slices
(DB_FLUSH_SLICE_ROWS) drained back-to-back. There is no row cap:
the only early trigger is the 100MB buffer byte cap
(DB_BUFFER_MAX_BYTES), which flushes early until back under the
cap. Writers/fetchers never execute or wait on a flush (cap hits
just wake the worker); the admin Flush now button queues the same
async drain. Tables flush in parallel, pipelines have a short
per-chunk timeout (WRITE_PIPELINE_TIMEOUT_SECONDS, default 15) with
split/retry, and live progress is in buffer_stats for admin.
Pause/shutdown flushes still drain everything synchronously; the
admin Flush button queues an async drain. Transient Turso timeouts
(VPN drops, slow pipelines) retry with backoff and failed rows stay
buffered for the next flush -- they never abort a scrape.
Checkpoints only persist once every buffered row they could cover
has committed. The scraper updates the latest-posts cache
immediately, and reads below merge buffered rows, so the UI sees new
data at once; only durability lags. DB_FLUSH_SECONDS=0 disables
buffering (write through immediately).

Set TURSO_DATABASE_URL (libsql://... or https://...) and
TURSO_AUTH_TOKEN to use Turso. Leave them unset for a local SQLite
file at DATABASE_PATH (default data/forum-index.db).

Parallel secondaries (TURSO_ROLLOVER=1 +
TURSO_SECONDARIES_ONLY=1 + TURSO_PARALLEL_SECONDARIES=1, >1
secondary): flush slices split across all secondaries at once,
posts hashed by id, topics/categories/state replicated, reads/
search merged+deduped across shards, limit errors skip +
redistribute that account's rows. Never the primary.
Multi-account rollover (only when TURSO_ROLLOVER=1): the primary
account is used first; SECONDARY_TURSO_ACCOUNTS holds semicolon-
separated alternating URL/token pairs. A quota/limit error
(storage/rows/requests, 429, 403-with-limit-message) switches
reads AND writes to the next account at the pipeline layer: the
schema is created there, the failed pipeline retries there, and
buffered rows are never lost (a flush slice simply commits to the
new account). The active index/reason persist in a local state
file plus a scrape_state marker in the active DB, so restarts
resume on the rolled-over account. With rollover off, secondaries
are ignored completely. Data is NOT migrated between accounts:
after a switch, reads serve the new account (the scraper refills
it; checkpoints buffered at switch time carry over).
"""
from __future__ import annotations

import atexit
import collections
import concurrent.futures
import inspect
import json
import os
import re
import sqlite3
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Sequence

from .config import CONFIG
from .searching import (fts_match_expr, is_token_query, like_pattern,
                        matches_query, query_tokens)

# One Turso pipeline is bounded by ALL of: statement count, total bind
# args (a proxy for row work incl. FTS-trigger/index maintenance:
# 12,000 args = twelve 100-row post upserts = 1,200 posts) and
# estimated bytes (WRITE_PIPELINE_MAX_BYTES, default 512 KiB).
# Whichever hits first ends the pipeline; a single oversized
# statement goes alone.
_PIPELINE_MAX_STATEMENTS = 100
_PIPELINE_MAX_ARGS = 12_000
# A failed multi-statement pipeline splits in half, at most this deep
# (a 1,200-post pipeline drills to ~19-post pieces); a lone statement
# gets one retry after each delay here. Splitting is what rescues a
# size-related timeout: the halves are small enough to commit.
_PIPELINE_MAX_SPLIT_DEPTH = 6
_PIPELINE_RETRY_DELAYS = (0.5, 1.5)
# Circuit breaker: this many pipeline failures with zero successes in
# one batch means Turso is down, not that chunks are too big -- stop
# splitting/retrying/starting chunks and fail the batch fast so the
# flush lock is released and only failed rows retry next flush.
_PIPELINE_OUTAGE_FAILURES = 8


class BatchWriteError(RuntimeError):
    """Some statements in a batch did not commit.

    ``failed_indices`` are positions in the statement list passed to
    _batch_direct; every other statement committed. Callers map the
    indices back to rows/keys so only failed work is retried."""

    def __init__(self, message: str, failed_indices: Sequence[int] = ()):
        super().__init__(message)
        self.failed_indices = tuple(failed_indices)


class PartialWriteError(RuntimeError):
    """Some rows/keys in an upsert did not commit; the rest did.

    ``failed_keys`` are the row IDs (or scrape_state keys) to merge
    back into the write buffer; committed rows are never re-sent."""

    def __init__(self, message: str, failed_keys: Iterable[Any] = ()):
        super().__init__(message)
        self.failed_keys = frozenset(failed_keys)

SCHEMA = [
    """
    CREATE TABLE IF NOT EXISTS categories (
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL,
        description TEXT DEFAULT '',
        group_name TEXT DEFAULT '',
        topic_count INTEGER DEFAULT 0,
        post_count INTEGER DEFAULT 0,
        last_post_at TEXT DEFAULT '',
        last_post_by TEXT DEFAULT '',
        updated_at TEXT DEFAULT ''
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS topics (
        id INTEGER PRIMARY KEY,
        category_id INTEGER DEFAULT 0,
        title TEXT NOT NULL DEFAULT '',
        author TEXT DEFAULT '',
        replies INTEGER DEFAULT 0,
        views INTEGER DEFAULT 0,
        sticky INTEGER DEFAULT 0,
        closed INTEGER DEFAULT 0,
        last_post_at TEXT DEFAULT '',
        last_post_by TEXT DEFAULT '',
        scraped_at TEXT DEFAULT ''
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS posts (
        id INTEGER PRIMARY KEY,
        topic_id INTEGER NOT NULL DEFAULT 0,
        category_id INTEGER DEFAULT 0,
        author TEXT DEFAULT '',
        body_text TEXT DEFAULT '',
        body_bbcode TEXT DEFAULT '',
        created_at TEXT DEFAULT '',
        edited_at TEXT DEFAULT '',
        position INTEGER DEFAULT 0,
        scraped_at TEXT DEFAULT ''
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_posts_created ON posts(created_at DESC, id DESC)",
    "CREATE INDEX IF NOT EXISTS idx_posts_topic ON posts(topic_id, position, id)",
    "CREATE INDEX IF NOT EXISTS idx_posts_author ON posts(author)",
    "CREATE INDEX IF NOT EXISTS idx_topics_category ON topics(category_id, last_post_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_topics_title ON topics(title)",
    "CREATE INDEX IF NOT EXISTS idx_posts_author_created ON posts(author, created_at DESC, id DESC)",
    "CREATE INDEX IF NOT EXISTS idx_posts_category_created ON posts(category_id, created_at DESC, id DESC)",
    "CREATE INDEX IF NOT EXISTS idx_topics_last_post ON topics(last_post_at DESC, id DESC)",
    "CREATE INDEX IF NOT EXISTS idx_topics_category_sticky ON topics(category_id, sticky DESC, last_post_at DESC, id DESC)",
    """
    CREATE TABLE IF NOT EXISTS scrape_state (
        key TEXT PRIMARY KEY,
        value TEXT DEFAULT '',
        updated_at TEXT DEFAULT ''
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS scrape_runs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        started_at TEXT DEFAULT '',
        finished_at TEXT DEFAULT '',
        mode TEXT DEFAULT '',
        pages INTEGER DEFAULT 0,
        topics INTEGER DEFAULT 0,
        posts INTEGER DEFAULT 0,
        errors INTEGER DEFAULT 0,
        note TEXT DEFAULT ''
    )
    """,
]

# --------------------------------------------------------------------------
# Full-text search (FTS5), optional: created best-effort by init_schema.
#
# External-content tables (content='posts'/'topics') store only the
# inverted index, never a second copy of the text, and detail='none'
# drops term positions (we only need term/prefix AND queries, never
# phrase/NEAR) -- together that keeps the index a small fraction of
# the posts table, which matters against Turso's free 5 GB. Triggers
# maintain the index on every insert/update/delete, so buffered
# flushes, write-through upserts and direct SQL all stay indexed with
# no write-path code; the UPDATE triggers' WHEN clauses skip the
# delete+reinsert when a re-scrape changed no indexed text.
#
# posts_fts covers body_text + body_bbcode + author; topics_fts
# (title + author) preserves the old "search also matches topic
# titles" behaviour without denormalising titles into every post.
#
# If FTS5 is unavailable (unknown on Turso/libSQL until deployed) or
# creation/backfill fails for any reason, init_schema drops the
# triggers (so post writes can never fail on a half-built index),
# marks FTS unavailable, and search falls back to LIKE -- slower,
# never broken. See Database._init_fts / search_posts.
# --------------------------------------------------------------------------

_FTS_TABLES = ("posts_fts", "topics_fts")
_FTS_TRIGGERS = ("posts_fts_ai", "posts_fts_ad", "posts_fts_au",
                 "topics_fts_ai", "topics_fts_ad", "topics_fts_au")
# scrape_state marker: set only after a successful backfill rebuild,
# so a crash mid-backfill retries on next startup instead of serving
# a silently incomplete index.
_FTS_MARKER_KEY = "fts_backfill_v1"
_FTS_MARKER_DONE = "done"
# scrape_state keys recording Turso rollover state in the active DB.
_ROLLOVER_INDEX_KEY = "turso_rollover_active_index"
_ROLLOVER_REASON_KEY = "turso_rollover_switch_reason"
_ROLLOVER_AT_KEY = "turso_rollover_switched_at"


def _fts_schema(detail_none: bool) -> list[str]:
    """CREATE statements for the FTS tables + maintenance triggers.

    Preferred variant uses detail='none' + diacritic folding; the
    plain variant is the retry if a libSQL build rejects either
    option but supports basic FTS5."""
    options = (", tokenize='unicode61 remove_diacritics 2', "
               "detail='none'") if detail_none else ""
    return [
        f"""CREATE VIRTUAL TABLE IF NOT EXISTS posts_fts USING fts5(
            body_text, body_bbcode, author,
            content='posts', content_rowid='id'{options})""",
        f"""CREATE VIRTUAL TABLE IF NOT EXISTS topics_fts USING fts5(
            title, author,
            content='topics', content_rowid='id'{options})""",
        """CREATE TRIGGER IF NOT EXISTS posts_fts_ai
           AFTER INSERT ON posts BEGIN
             INSERT INTO posts_fts(rowid, body_text, body_bbcode, author)
             VALUES (new.id, new.body_text, new.body_bbcode, new.author);
           END""",
        """CREATE TRIGGER IF NOT EXISTS posts_fts_ad
           AFTER DELETE ON posts BEGIN
             INSERT INTO posts_fts(posts_fts, rowid, body_text,
                                   body_bbcode, author)
             VALUES ('delete', old.id, old.body_text, old.body_bbcode,
                     old.author);
           END""",
        """CREATE TRIGGER IF NOT EXISTS posts_fts_au
           AFTER UPDATE ON posts
           WHEN old.body_text IS NOT new.body_text
             OR old.body_bbcode IS NOT new.body_bbcode
             OR old.author IS NOT new.author
           BEGIN
             INSERT INTO posts_fts(posts_fts, rowid, body_text,
                                   body_bbcode, author)
             VALUES ('delete', old.id, old.body_text, old.body_bbcode,
                     old.author);
             INSERT INTO posts_fts(rowid, body_text, body_bbcode, author)
             VALUES (new.id, new.body_text, new.body_bbcode, new.author);
           END""",
        """CREATE TRIGGER IF NOT EXISTS topics_fts_ai
           AFTER INSERT ON topics BEGIN
             INSERT INTO topics_fts(rowid, title, author)
             VALUES (new.id, new.title, new.author);
           END""",
        """CREATE TRIGGER IF NOT EXISTS topics_fts_ad
           AFTER DELETE ON topics BEGIN
             INSERT INTO topics_fts(topics_fts, rowid, title, author)
             VALUES ('delete', old.id, old.title, old.author);
           END""",
        """CREATE TRIGGER IF NOT EXISTS topics_fts_au
           AFTER UPDATE ON topics
           WHEN old.title IS NOT new.title
             OR old.author IS NOT new.author
           BEGIN
             INSERT INTO topics_fts(topics_fts, rowid, title, author)
             VALUES ('delete', old.id, old.title, old.author);
             INSERT INTO topics_fts(rowid, title, author)
             VALUES (new.id, new.title, new.author);
           END""",
    ]


def utcnow() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


# --------------------------------------------------------------------------
# Turso HTTP client
# --------------------------------------------------------------------------

def _typed_arg(value: Any) -> dict:
    if value is None:
        return {"type": "null"}
    if isinstance(value, bool):
        return {"type": "integer", "value": str(max(-2**63, min(int(value), 2**63 - 1)))}
    if isinstance(value, int):
        return {"type": "integer", "value": str(max(-2**63, min(value, 2**63 - 1)))}
    if isinstance(value, float):
        return {"type": "float", "value": repr(value)}
    return {"type": "text", "value": str(value)}


def _untyped(cell: dict) -> Any:
    kind = cell.get("type")
    if kind == "null":
        return None
    value = cell.get("value")
    if kind == "integer":
        try:
            return int(value)
        except (TypeError, ValueError):
            return value
    if kind == "float":
        try:
            return float(value)
        except (TypeError, ValueError):
            return value
    return value


class TursoClient:
    """Minimal libSQL Hrana-over-HTTP client (stdlib only)."""

    def __init__(self, url: str, token: str):
        base = url.strip().rstrip("/")
        for scheme in ("libsql://", "turso://", "wss://", "ws://"):
            if base.startswith(scheme):
                base = "https://" + base[len(scheme):]
                break
        self.base = base
        self.token = token
        self.timeout = 30.0  # Database sets WRITE_PIPELINE_TIMEOUT_SECONDS

    def pipeline(self, statements: Sequence[tuple[str, Sequence[Any]]], timeout: float | None = None) -> list[list[dict]]:
        """Run statements in one pipeline; return rows (list of dicts) per statement."""
        requests = [
            {
                "type": "execute",
                "stmt": {"sql": sql, "args": [_typed_arg(a) for a in args]},
            }
            for sql, args in statements
        ]
        requests.append({"type": "close"})
        body = json.dumps({"requests": requests}).encode()
        req = urllib.request.Request(
            f"{self.base}/v2/pipeline",
            data=body,
            headers={
                "Authorization": f"Bearer {self.token}",
                "Content-Type": "application/json",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.timeout) as resp:
                payload = json.loads(resp.read().decode())
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode(errors="replace")[:500]
            raise RuntimeError(f"Turso HTTP {exc.code}: {detail}") from exc

        results: list[list[dict]] = []
        for item in payload.get("results", []):
            if item.get("type") == "error":
                err = item.get("error") or {}
                raise RuntimeError(f"Turso SQL error: {err.get('message', err)}")
            result = item.get("response", {}).get("result") or {}
            cols = [c.get("name") for c in result.get("cols", [])]
            rows = [
                {cols[i]: _untyped(cell) for i, cell in enumerate(row)}
                for row in result.get("rows", [])
            ]
            results.append(rows)
        # The trailing "close" produces no result entry on some
        # versions and an empty one on others; normalise to exactly
        # one result per statement either way.
        while len(results) < len(statements):
            results.append([])
        return results[:len(statements)]


# --------------------------------------------------------------------------
# Unified database
# --------------------------------------------------------------------------

class Database:
    def __init__(self, config=CONFIG):
        self.config = config
        self._lock = threading.Lock()
        self.turso: TursoClient | None = None
        self._sqlite: sqlite3.Connection | None = None
        # Concurrent-write budget. getattr keeps old Config-like test
        # doubles working.
        self.write_concurrency = max(
            1, min(int(getattr(config, "write_concurrency", 8) or 8), 32))
        self.pipeline_timeout = max(2.0, min(float(
            getattr(config, "write_pipeline_timeout_seconds", 15.0)
            or 15.0), 60.0))
        self.write_batch_rows = max(
            1, min(int(getattr(config, "write_batch_rows", 100) or 100), 100))
        self.write_pipeline_max_bytes = max(
            16_384, min(int(getattr(config, "write_pipeline_max_bytes",
                                    524_288) or 524_288), 2_097_152))
        # Rows per timer/cap flush slice (see flush_buffer).
        self.flush_slice_rows = max(
            1, int(getattr(config, "db_flush_slice_rows", 2000) or 2000))
        self._retry_delays = _PIPELINE_RETRY_DELAYS
        # Caps simultaneous Turso pipelines across ALL caller threads
        # (scraper writers + batch chunking + web reads of writes).
        self._pipeline_semaphore = threading.BoundedSemaphore(
            self.write_concurrency)
        # --- posts indexed count (all accounts, background) ---
        try:
            self.posts_count_refresh_seconds = max(
                0.0, min(float(getattr(
                    config, "posts_count_refresh_seconds", 3600.0) or 0),
                    86400.0))
        except (TypeError, ValueError):
            self.posts_count_refresh_seconds = 3600.0
        self._posts_count_lock = threading.Lock()
        self._posts_count_refresh_lock = threading.Lock()
        baseline = int(getattr(config, "posts_count_baseline", 0) or 0)
        self._posts_count_baseline = baseline
        # True once Turso state restore / a real recount lands:
        # seed sources (local file, JSONPad pull) must not
        # override an authoritative total afterwards.
        self._posts_count_authoritative = False
        self._posts_count_total: int | None = baseline or None
        # Per-category incremental counter; total = sum. Seed
        # (last known total, distribution unknown) sits in
        # "uncategorised" and is labelled seeded.
        self._posts_by_category: dict[str, int] = (
            {"uncategorised": baseline} if baseline else {})
        self._posts_count_seeded = bool(baseline)
        self._counted_post_ids: set = set()
        self._jsonpad_pending = 0
        self._jsonpad_synced_total: int | None = None
        self._jsonpad_remote_total: int | None = None
        self._jsonpad_error = ""
        self._jsonpad_last_pull_at = ""
        self._jsonpad_counter_missing = False
        self._jsonpad_pull_started = False
        self._jsonpad_thread: threading.Thread | None = None
        self._posts_count_per_account: list[dict] = []
        self._posts_count_updated_at = ""
        self._posts_count_updated_monotonic = 0.0
        self._posts_count_error = ""
        self._posts_count_stale = True
        self._posts_count_stop = threading.Event()
        self._posts_count_thread: threading.Thread | None = None
        # (monotonic, total) samples from successful count refreshes,
        # for the rolling posts/sec rate (/api/posts-per-second).
        self._posts_count_samples: list[tuple[float, int]] = []
        # Scrape-activity fallback for posts/sec: timestamps of
        # newly-seen / accepted posts (deque of (monotonic, count),
        # pruned to ~2min). PPS must never read 0 while scraping,
        # even if the live-total delta is pinned by a flush clearing
        # the buffer or duplicate re-scrapes inflating high-water.
        self._recent_new_post_events: collections.deque = \
            collections.deque()
        self._recent_accepted_post_events: collections.deque = \
            collections.deque()
        self._last_post_activity_at = 0.0
        self._recent_topic_events: collections.deque = \
            collections.deque()
        self._last_topic_activity_at = 0.0
        self._activity_lock = threading.Lock()
        # Live total = DB total + buffered posts not already in DB.
        # With a 10-minute flush the DB count alone sits frozen
        # (posts/sec = 0) while thousands of posts sit buffered.
        # Buffered IDs are verified against the active DB in the
        # count refresher; unverified IDs count as new (corrected
        # within one refresh), verified duplicates never count.
        self._buffered_existing_post_ids: set = set()
        self._buffered_unverified_post_ids: set = set()
        self._inflight_post_ids: set = set()
        self._live_posts_high_water: int | None = None
        # --- write buffer (see module docstring) ---
        # getattr default 0 keeps old Config-like test doubles on the
        # immediate-write behaviour they were written against; the real
        # Config defaults DB_FLUSH_SECONDS to 600.
        try:
            self.flush_seconds = max(
                0.0, min(float(getattr(config, "db_flush_seconds", 0) or 0),
                         3600.0))
        except (TypeError, ValueError):
            self.flush_seconds = 0.0
        self.buffer_max_bytes = max(
            1, int(getattr(config, "db_buffer_max_bytes", 100_000_000)
                   or 100_000_000))
        self._buffer_lock = threading.Lock()
        self._flush_lock = threading.Lock()
        self._buf_categories: dict[Any, dict] = {}
        self._buf_topics: dict[Any, dict] = {}
        self._buf_posts: dict[Any, dict] = {}
        self._buf_states: dict[str, str] = {}
        self._buf_sizes: dict[str, dict[Any, int]] = {
            "categories": {}, "topics": {}, "posts": {}, "states": {}}
        # Monotonic sequence per buffered row/state. A checkpoint
        # state may persist in a flush slice once every row buffered
        # BEFORE it has committed (its seq is below the oldest
        # remaining row seq) -- previously states only rode along
        # when the buffer fully emptied, so under a permanent
        # backlog (flush slower than scrape) cursors NEVER persisted
        # and every restart re-scraped from page 1, re-upserting
        # duplicates while the posts count looked frozen.
        self._buffer_seq = 0
        self._buf_seqs: dict[str, dict[Any, int]] = {
            "categories": {}, "topics": {}, "posts": {}}
        self._buf_state_seqs: dict[str, int] = {}
        self._buffer_bytes = 0
        self._flushing = False
        self._flush_count = 0
        self._flushed_rows_total = 0
        self._last_flush_rows = 0
        self._last_flush_at = ""
        self._last_flush_reason = ""
        self._last_flush_error = ""
        # Cap-flush failure backoff: writers do not retry a failing
        # cap flush until this monotonic time (timer still retries).
        self._cap_retry_after = 0.0
        # Past 2x cap a writer may wait this long for the flush lock
        # (bounded backpressure, never indefinite); at cap it does
        # not wait at all.
        self._cap_hard_wait_seconds = 2.0
        self._flush_progress = {
            "active": False, "reason": "", "started_at": "",
            "attempted_rows": 0, "committed_rows": 0,
            "failed_rows": 0, "percent": 0.0, "elapsed_seconds": 0.0}
        self._flush_progress_started = 0.0
        self._flush_requests: list[tuple[str, int | None]] = []
        self._flush_requests_lock = threading.Lock()
        self._flush_deadline = time.monotonic() + self.flush_seconds
        self._flush_stop = threading.Event()
        self._flush_wake = threading.Event()
        self._flush_thread: threading.Thread | None = None
        self._closed = False
        # FTS5 search index: None = not probed yet (init_schema not
        # called; search tries FTS and falls back on error),
        # True = ready, False = unavailable -> LIKE fallback.
        self._fts_available: bool | None = None
        self._fts_error = ""
        # --- Turso multi-account rollover (TURSO_ROLLOVER=1 only) ---
        self._turso_rollover = bool(
            getattr(config, "turso_rollover", False))
        self._turso_clients: list = []
        self._turso_active_index = 0
        self._turso_switch_reason = ""
        self._turso_switched_at = ""
        self._turso_last_switch_error = ""
        self._turso_switch_lock = threading.RLock()
        self._turso_local = threading.local()
        self._turso_state_loaded = False
        # Parallel secondaries: per-account limit cooldowns.
        self._turso_limited_until: dict[int, float] = {}
        self._turso_limited_reason: dict[int, str] = {}
        if config.using_turso:
            for warning in getattr(
                    config, "turso_env_warnings", lambda: [])():
                print(f"Turso config warning: {warning}")
            accounts = getattr(config, "turso_accounts", None)
            if not accounts:
                accounts = [(config.turso_url, config.turso_token)]
            self._turso_clients = [
                TursoClient(url, token) for url, token in accounts]
            for client in self._turso_clients:
                client.timeout = self.pipeline_timeout
            if self._turso_rollover and len(self._turso_clients) > 1:
                self._load_turso_rollover_state()
            self.turso = self._turso_clients[self._turso_active_index]
            self.backend = "turso"
        else:
            path = config.database_path
            directory = os.path.dirname(os.path.abspath(path))
            os.makedirs(directory, exist_ok=True)
            self._sqlite = sqlite3.connect(path, check_same_thread=False)
            self._sqlite.row_factory = sqlite3.Row
            self._sqlite.execute("PRAGMA journal_mode=WAL")
            self._sqlite.execute("PRAGMA synchronous=NORMAL")
            self.backend = f"sqlite:{path}"
        if self.buffering_enabled:
            self._flush_thread = threading.Thread(
                target=self._flush_worker, name="db-flush-worker",
                daemon=True)
            self._flush_thread.start()
            # Last-resort durability on normal process exit; explicit
            # flush on pause/shutdown/admin is the primary path.
            atexit.register(self._flush_at_exit)
        self._start_posts_count_refresher()
        self._start_jsonpad_sync()

    @property
    def buffering_enabled(self) -> bool:
        return self.flush_seconds > 0

    @property
    def is_turso(self) -> bool:
        return self.turso is not None

    @property
    def effective_write_concurrency(self) -> int:
        """SQLite is single-writer; only Turso writes run in parallel."""
        return self.write_concurrency if self.turso else 1

    # -- Turso multi-account rollover -----------------------------------
    # Only active when TURSO_ROLLOVER=1 and secondaries are configured
    # (config.turso_accounts already enforces that). Switching happens
    # at the pipeline layer, so every read/write -- including a
    # buffered flush slice mid-flight -- retries on the next account
    # instead of failing; buffered rows are never dropped.

    def rollover_stats(self) -> dict:
        """Admin-facing rollover state (never includes URLs/tokens)."""
        total = len(self._turso_clients) if self.turso else 0
        return {
            "enabled": bool(self._turso_rollover and total > 1),
            "active_index": self._turso_active_index if total else 0,
            "active_account": (self._turso_active_index + 1
                               if total else 0),
            "total_accounts": total,
            "switch_reason": self._turso_switch_reason,
            "switched_at": self._turso_switched_at,
            "last_switch_error": self._turso_last_switch_error,
            # Per-account posts rows (all accounts, refreshed in the
            # background every POSTS_COUNT_REFRESH_SECONDS).
            "posts_per_account": self.posts_count_status(
                )["per_account"],
            "posts_total": self.posts_count_status()["total"],
            "posts_count_stale": self.posts_count_status()["stale"],
            "posts_count_updated_at": self.posts_count_status(
                )["updated_at"],
            "parallel_secondaries": self._parallel_secondaries,
            "limited_accounts": [
                i + 1 for i, until in
                self._turso_limited_until.items()
                if until > time.monotonic()],
            "available_accounts": (
                [i + 1 for i in self._available_shard_indices()]
                if total else []),
            # Bad (auth/mismatched pair) or limited accounts,
            # skipped for an hour; reasons are token-redacted.
            "unusable_accounts": [
                i + 1 for i, until in
                self._turso_limited_until.items()
                if until > time.monotonic()],
            "account_errors": {
                str(i + 1): reason for i, reason in
                self._turso_limited_reason.items()
                if self._turso_limited_until.get(i, 0)
                > time.monotonic()},
        }


    # -- parallel secondary shards -------------------------------------
    # When TURSO_ROLLOVER=1 + TURSO_SECONDARIES_ONLY=1 +
    # TURSO_PARALLEL_SECONDARIES=1 and >1 secondary is configured,
    # config.turso_accounts contains ONLY secondaries (never the
    # primary) and flush slices split across all of them at once:
    # posts hash by id (same post -> same account, dedupe-safe),
    # topics/categories/scrape_state/counter replicate to every
    # account (joins + checkpoints work on each shard), and reads/
    # search merge + dedupe across shards -- including the account
    # holding pre-sharding data. A limit error marks that account
    # limited (skipped for writes/reads) and its post rows
    # redistribute to the next available secondary.

    @property
    def _parallel_secondaries(self) -> bool:
        return bool(
            self.turso is not None
            and self._turso_rollover
            and getattr(self.config, "turso_secondaries_only", False)
            and getattr(self.config, "turso_parallel_secondaries",
                        True)
            and len(self._turso_clients) > 1)

    def _available_shard_indices(self, exclude=()) -> list[int]:
        now = time.monotonic()
        available = [
            i for i in range(len(self._turso_clients))
            if i not in exclude
            and self._turso_limited_until.get(i, 0) <= now]
        if available:
            return available
        # All limited/excluded: return the rest so the error
        # surfaces (and rows stay buffered) instead of vanishing.
        return [i for i in range(len(self._turso_clients))
                if i not in exclude]

    def _mark_shard_limited(self, index: int, exc) -> None:
        self._turso_limited_until[index] = time.monotonic() + 3600
        self._turso_limited_reason[index] = \
            self._sanitise_rollover_reason(str(exc))
        print(f"Turso account {index + 1}/"
              f"{len(self._turso_clients)} unusable (limited or "
              f"bad auth pair), skipping + redistributing for "
              f"1h: {self._turso_limited_reason[index]}")

    def _shard_index_for_post(self, post_id, available=None) -> int:
        total = len(self._turso_clients)
        home = int(post_id) % total
        available = (self._available_shard_indices()
                     if available is None else available)
        if home in available:
            return home
        for offset in range(1, total + 1):
            candidate = (home + offset) % total
            if candidate in available:
                return candidate
        return home

    def _query_shard(self, index: int, sql: str, args=(),
                     timeout: float | None = None):
        try:
            try:
                return self._turso_clients[index].pipeline(
                    [(sql, list(args))], timeout=timeout)[0]
            except TypeError:
                # Test doubles / older clients without timeout kw.
                return self._turso_clients[index].pipeline(
                    [(sql, list(args))])[0]
        except Exception as exc:
            if self._is_turso_account_error(exc):
                self._mark_shard_limited(index, exc)
            raise

    def _query_all_shards(self, sql: str, args=(), timeout: float | None = None):
        """[(index, rows)] from every available secondary in
        parallel. A failed/limited shard is skipped when at least
        one succeeds (partial merge beats no results); all failing
        raises the first error."""
        indices = self._available_shard_indices()
        results: dict[int, list] = {}
        errors: dict[int, Exception] = {}

        def run(index):
            try:
                results[index] = self._query_shard(index, sql, args, timeout=timeout)
            except Exception as exc:  # noqa: BLE001 - merged below
                errors[index] = exc

        if len(indices) == 1:
            run(indices[0])
        else:
            with concurrent.futures.ThreadPoolExecutor(
                    max_workers=len(indices),
                    thread_name_prefix="turso-read") as pool:
                list(pool.map(run, indices))
        if not results and errors:
            raise errors[indices[0]]
        return [(i, results[i]) for i in indices if i in results]

    @staticmethod
    def _dedupe_rows(rows, key="id"):
        """Dedupe merged shard rows by id, preferring the row with
        BBCode / longer body (a redistributed duplicate may be the
        text-only backfill copy)."""
        by_key: dict = {}
        order: list = []
        for row in rows:
            k = row.get(key)
            if k not in by_key:
                by_key[k] = row
                order.append(k)
                continue
            old = by_key[k]
            score = lambda r: (bool(r.get("body_bbcode")),
                               len(r.get("body_text") or ""),
                               len(r.get("title") or ""))
            if score(row) > score(old):
                by_key[k] = row
        return [by_key[k] for k in order]

    def _query_merged(self, sql: str, args=(), key="id"):
        if not self._parallel_secondaries:
            return self.query(sql, args)
        rows = []
        for _index, shard_rows in self._query_all_shards(sql, args):
            rows.extend(shard_rows)
        return self._dedupe_rows(rows, key=key)

    # -- posts indexed count across ALL accounts -----------------------
    # The active-account COUNT(*) in stats() stopped being the real
    # total once rollover existed (posts live on every account), and
    # the 60s stats TTL made it look frozen. A background thread now
    # sums SELECT COUNT(*) FROM posts over every account -- primary +
    # secondaries when TURSO_ROLLOVER=1 (config.turso_accounts
    # already enforces that), primary only otherwise -- every
    # POSTS_COUNT_REFRESH_SECONDS (default 15). Direct pipelines per
    # client: counting a quota-exhausted primary must never trigger
    # a rollover switch. Failures keep that account's last good
    # count and mark the total stale.

    def _start_posts_count_refresher(self) -> None:
        if self._closed:
            return
        thread = self._posts_count_thread
        if thread is not None and thread.is_alive():
            return
        self._posts_count_stop.clear()
        self._posts_count_thread = threading.Thread(
            target=self._posts_count_worker,
            name="posts-count-refresher", daemon=True)
        self._posts_count_thread.start()


    _JSONPAD_REASON = (
        "JSONPad item holds {total, by_category, epoch, updated}; "
        "pulled at startup (only raises local total, same epoch), "
        "updated every sync interval. Turso scrape_state "
        "(posts_counter_v1) is authoritative fallback. Mind "
        "JSONPad plan rate limits: 120s = 720 writes/day.")

    def _jsonpad_status(self) -> dict:
        return {
            "enabled": bool(getattr(
                self.config, "jsonpad_token", "")),
            "mode": "startup_pull_periodic_update",
            "writes_enabled": True,
            "reason": self._JSONPAD_REASON,
            "pending": 0,
            "remote_total": self._jsonpad_remote_total,
            "synced_total": self._jsonpad_synced_total,
            "sync_seconds": float(getattr(
                self.config, "jsonpad_sync_seconds", 120.0)
                or 120.0),
            "list": str(getattr(
                self.config, "jsonpad_list", "posts-counter")),
            "item": str(getattr(
                self.config, "jsonpad_item", "posts-counter")),
            "counter_missing": self._jsonpad_counter_missing,
            "action_required": (
                "set JSONPAD_TOKEN and create the JSONPad list/item "
                "(or let first update create them); total is safe "
                "in Turso scrape_state meanwhile"
                if self._jsonpad_counter_missing else ""),
            "last_pull_at": self._jsonpad_last_pull_at,
            "error": self._jsonpad_error}

    def _normalize_by_category_locked(self, total: int) -> None:
        """Keep by_category summing to total (caller holds lock).

        A recount/restore total is authoritative; if the stored
        distribution no longer sums to it (stale local file, seed),
        collapse to uncategorised rather than letting the next
        increment resurrect a wrong total from the distribution."""
        if sum(self._posts_by_category.values()) != int(total):
            self._posts_by_category = (
                {"uncategorised": int(total)} if total else {})

    def _posts_count_state_file(self) -> str:
        base = str(getattr(self.config, "database_path", "")
                   or "data/forum-index.db")
        return base + ".posts-count.json"

    def _load_posts_count_state(self) -> None:
        """Seed the incremental counter from the persisted local
        state file, so a restart shows the last known total
        instead of 0/baseline while Turso state is restored.
        A larger same-epoch file total wins over the
        POSTS_COUNT_BASELINE seed; a different epoch is a counter
        reset and the file is ignored."""
        try:
            with open(self._posts_count_state_file(),
                      encoding="utf-8") as handle:
                state = json.load(handle)
            total = int(state["total"])
            per_account = state.get("per_account") or []
            if state.get("epoch", "") != getattr(
                    self.config, "posts_counter_epoch", ""):
                return  # incl. pre-epoch files after a reset
        except Exception:
            return
        with self._posts_count_lock:
            seed_only = (self._posts_count_total is None or
                         self._posts_count_total
                         == self._posts_count_baseline)
            if (not self._posts_count_authoritative and seed_only
                    and total > (self._posts_count_total or 0)):
                by_cat = {str(k): int(v) for k, v in
                          (state.get("by_category") or {}).items()}
                self._posts_by_category = by_cat
                self._posts_count_total = total
                self._normalize_by_category_locked(total)
                self._posts_count_per_account = per_account
                self._posts_count_updated_at = str(
                    state.get("updated_at", ""))
                self._posts_count_seeded = bool(state.get("seeded"))
                self._live_posts_high_water = self._posts_count_total

    def _persist_posts_count_state(self) -> None:
        with self._posts_count_lock:
            state = {"total": self._posts_count_total,
                     "per_account": self._posts_count_per_account,
                     "by_category": dict(self._posts_by_category),
                     "jsonpad": self._jsonpad_status(),
                     "seeded": self._posts_count_seeded,
                     "epoch": getattr(
                         self.config, "posts_counter_epoch", ""),
                     "updated_at": self._posts_count_updated_at}
        if state["total"] is None:
            return
        try:
            path = self._posts_count_state_file()
            os.makedirs(os.path.dirname(os.path.abspath(path)),
                        exist_ok=True)
            with open(path + ".tmp", "w", encoding="utf-8") as fh:
                json.dump(state, fh)
            os.replace(path + ".tmp", path)
        except OSError:
            pass

    def _increment_posts_counter(self, posts,
                                 note_activity: bool = False) -> None:
        """Count committed posts per category. Verified existing
        (re-scrapes) and already-counted IDs don't count."""
        rows = [(p["id"], p.get("category_id") or 0)
                if isinstance(p, dict) else (p, 0) for p in posts]
        ids = {pid for pid, _cat in rows}
        with self._buffer_lock:
            existing = set(self._buffered_existing_post_ids)
            self._buffered_existing_post_ids -= ids
            self._buffered_unverified_post_ids -= ids
        seen_new: set = set()
        new = []
        for pid, cat in rows:
            if pid in existing or pid in self._counted_post_ids \
                    or pid in seen_new:
                continue
            seen_new.add(pid)
            new.append((pid, cat))
        if not new:
            return
        if note_activity:
            self._note_post_activity(len(new), len(new))
        self._counted_post_ids |= {pid for pid, _c in new}
        with self._posts_count_lock:
            if self._posts_count_total is not None:
                self._normalize_by_category_locked(
                    self._posts_count_total)
            for _pid, cat in new:
                key = str(cat) if cat else "uncategorised"
                self._posts_by_category[key] = \
                    self._posts_by_category.get(key, 0) + 1
            self._posts_count_total = sum(
                self._posts_by_category.values())
            for entry in self._posts_count_per_account:
                if entry.get("active"):
                    entry["posts"] = int(entry.get("posts") or 0) \
                        + len(new)
                    break
            self._posts_count_updated_at = utcnow()
            self._posts_count_updated_monotonic = time.monotonic()
        # JSONPad mirrors the counter JSON every sync interval;
        # Turso scrape_state is authoritative. Total persists via Turso
        # scrape_state on flush + the local state file here.
        self._persist_posts_count_state()

    _POSTS_COUNTER_KEY = "posts_counter_v1"

    def _counter_state_json(self) -> str:
        with self._posts_count_lock:
            return json.dumps({
                "total": self._posts_count_total,
                "by_category": dict(self._posts_by_category),
                "jsonpad": self._jsonpad_status(),
                "seeded": self._posts_count_seeded,
                "epoch": getattr(self.config, "posts_counter_epoch", ""),
                "updated_at": self._posts_count_updated_at})

    def _restore_posts_counter_state(self) -> None:
        try:
            if self._parallel_secondaries:
                # Counter replicates to all secondaries; take the
                # largest same-epoch total (a limited shard may
                # hold an older copy).
                candidates = []
                for _i, rows in self._query_all_shards(
                        "SELECT value FROM scrape_state WHERE key=?",
                        [self._POSTS_COUNTER_KEY]):
                    for row in rows:
                        try:
                            cand = json.loads(
                                row.get("value") or "{}")
                        except Exception:
                            continue
                        if cand.get("epoch", "") == getattr(
                                self.config,
                                "posts_counter_epoch", ""):
                            candidates.append(cand)
                if not candidates:
                    return
                state = max(candidates, key=lambda c: int(
                    c.get("total") or 0))
            else:
                rows = self.query(
                    "SELECT value FROM scrape_state WHERE key=?",
                    [self._POSTS_COUNTER_KEY])
                if not rows:
                    return
                state = json.loads(rows[0].get("value") or "{}")
            if state.get("epoch", "") != getattr(
                    self.config, "posts_counter_epoch", ""):
                return  # counter reset epoch: start from zero
            by_cat = {str(k): int(v) for k, v in
                      (state.get("by_category") or {}).items()}
            total = int(state.get("total") or sum(by_cat.values()))
        except Exception:
            return  # seed fallback (env/last known) stands
        with self._posts_count_lock:
            # Restored state wins over the baseline seed (incl.
            # baseline 0 -> total None/0): a redeploy restores the
            # live total. Only a larger baseline seed stands.
            if total >= (self._posts_count_total or 0) and total > 0:
                self._posts_by_category = by_cat
                self._posts_count_total = total
                self._normalize_by_category_locked(total)
                self._posts_count_seeded = bool(state.get("seeded"))
                self._posts_count_updated_at = str(
                    state.get("updated_at", ""))
                self._live_posts_high_water = \
                    self._posts_count_total
                self._posts_count_authoritative = True

    # -- JSONPad: startup pull + periodic counter JSON update ----
    # api.jsonpad.io lists/items, x-api-token header. Item data is
    # {total, by_category, epoch, updated}. Pull only ever RAISES
    # the local total (same epoch); updates write the live total
    # every JSONPAD_SYNC_SECONDS (default 120). Turso scrape_state
    # remains authoritative if JSONPad is down/unconfigured.
    def _jsonpad_url(self, suffix: str = "") -> str:
        lst = urllib.parse.quote(
            str(getattr(self.config, "jsonpad_list",
                        "posts-counter")), safe="")
        item = urllib.parse.quote(
            str(getattr(self.config, "jsonpad_item",
                        "posts-counter")), safe="")
        return (f"https://api.jsonpad.io/lists/{lst}/items/"
                f"{item}{suffix}")

    @staticmethod
    def _jsonpad_parse(data):
        """Find {total,...} in item response shapes:
        {data:{total}}, {total}, nested item wrappers."""
        if not isinstance(data, dict):
            return None
        if data.get("total") is not None:
            return data
        for key in ("data", "item", "result"):
            found = Database._jsonpad_parse(data.get(key))
            if found is not None:
                return found
        return None

    def _jsonpad_request(self, method: str = "GET",
                         payload: dict | None = None,
                         url: str | None = None):
        token = str(getattr(self.config, "jsonpad_token", ""))
        headers = {"Accept": "application/json",
                   "x-api-token": token}
        body = None
        if payload is not None:
            body = json.dumps(payload).encode()
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(
            url or self._jsonpad_url("?includeData=true")
            if method == "GET" else (url or self._jsonpad_url("/data")),
            data=body, headers=headers, method=method)
        with urllib.request.urlopen(request, timeout=10) as resp:
            raw = resp.read().decode() or "{}"
            return json.loads(raw)

    def _jsonpad_counter_payload(self) -> dict:
        status = self.posts_count_status()
        by_category = {
            k: v for k, v in
            (status.get("by_category") or {}).items()
            if k != "buffered"}
        return {
            "name": str(getattr(self.config, "jsonpad_item",
                                "posts-counter")),
            "total": int(status.get("total") or 0),
            "by_category": by_category,
            "epoch": getattr(self.config, "posts_counter_epoch", ""),
            "updated": utcnow()}

    def _jsonpad_pull(self) -> None:
        try:
            data = self._jsonpad_request("GET")
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                self._jsonpad_counter_missing = True
                self._jsonpad_remote_total = None
                self._jsonpad_last_pull_at = utcnow()
                self._jsonpad_error = ""
                return
            raise
        remote = self._jsonpad_parse(data)
        self._jsonpad_last_pull_at = utcnow()
        if not remote or remote.get("total") is None:
            self._jsonpad_remote_total = None
            self._jsonpad_error = ""
            return
        self._jsonpad_counter_missing = False
        remote_total = int(remote["total"])
        self._jsonpad_remote_total = remote_total
        epoch = getattr(self.config, "posts_counter_epoch", "")
        if remote.get("epoch", epoch) != epoch:
            return
        with self._posts_count_lock:
            if remote_total > (self._posts_count_total or 0):
                by_cat = remote.get("by_category") or {}
                if by_cat and sum(
                        int(v) for v in by_cat.values()
                        ) == remote_total:
                    self._posts_by_category = {
                        str(k): int(v) for k, v in by_cat.items()}
                else:
                    delta = remote_total - \
                        (self._posts_count_total or 0)
                    self._posts_by_category["uncategorised"] = \
                        self._posts_by_category.get(
                            "uncategorised", 0) + delta
                self._posts_count_total = remote_total
                self._live_posts_high_water = remote_total
                self._posts_count_authoritative = True
        self._jsonpad_error = ""

    def _jsonpad_update(self) -> None:
        payload = self._jsonpad_counter_payload()
        try:
            self._jsonpad_request("PUT", payload)
        except urllib.error.HTTPError as exc:
            if exc.code != 404:
                raise
            # Create list (ignore exists) then item.
            lst = str(getattr(self.config, "jsonpad_list",
                              "posts-counter"))
            try:
                self._jsonpad_request(
                    "POST",
                    {"name": lst, "pathName": lst},
                    url="https://api.jsonpad.io/lists")
            except Exception:
                pass
            self._jsonpad_request(
                "POST", payload,
                url=(f"https://api.jsonpad.io/lists/"
                     f"{urllib.parse.quote(lst, safe='')}/items"))
        self._jsonpad_counter_missing = False
        self._jsonpad_synced_total = payload["total"]
        self._jsonpad_remote_total = payload["total"]
        self._jsonpad_error = ""

    def _start_jsonpad_sync(self) -> None:
        if not getattr(self.config, "jsonpad_token", ""):
            self._jsonpad_counter_missing = True
            return
        if self._jsonpad_pull_started:
            return
        self._jsonpad_pull_started = True
        self._jsonpad_thread = threading.Thread(
            target=self._jsonpad_worker,
            name="jsonpad-sync", daemon=True)
        self._jsonpad_thread.start()

    def _jsonpad_worker(self) -> None:
        interval = float(getattr(
            self.config, "jsonpad_sync_seconds", 120.0) or 120.0)
        try:
            self._jsonpad_pull()
        except Exception as exc:  # noqa: BLE001
            self._jsonpad_error = str(exc)[:200]
        while not self._closed:
            # Sleep in slices so close() is not blocked 2 minutes.
            waited = 0.0
            while waited < interval and not self._closed:
                time.sleep(min(5.0, interval - waited))
                waited += 5.0
            if self._closed:
                break
            try:
                if getattr(self.config, "site_only", False):
                    self._jsonpad_pull()  # site reads, never writes
                    self._load_posts_count_state()
                else:
                    self._jsonpad_update()
            except Exception as exc:  # noqa: BLE001
                self._jsonpad_error = str(exc)[:200]

    def _note_post_activity(self, new_count: int,
                            accepted_count: int,
                            at: float | None = None) -> None:
        at = time.monotonic() if at is None else at
        with self._activity_lock:
            if new_count:
                self._recent_new_post_events.append((at, int(new_count)))
            # Accepted/duplicates/topic enumeration NEVER count
            # toward posts/sec: real new unique posts only.
            if new_count:
                self._last_post_activity_at = at
            cutoff = at - 180.0
            for events in (self._recent_new_post_events,):
                while events and events[0][0] < cutoff:
                    events.popleft()

    def note_topic_activity(self, count: int) -> None:
        """Enumeration activity. Diagnostic only; never PPS."""
        if not count:
            return
        at = time.monotonic()
        with self._activity_lock:
            self._recent_topic_events.append((at, int(count)))
            self._last_topic_activity_at = at
            cutoff = at - 180.0
            while self._recent_topic_events and \
                    self._recent_topic_events[0][0] < cutoff:
                self._recent_topic_events.popleft()

    def _topic_activity_per_second(self, now: float) -> float:
        with self._activity_lock:
            if not self._last_topic_activity_at \
                    or now - self._last_topic_activity_at > 30.0:
                return 0.0
            window = [(t, n) for t, n in self._recent_topic_events
                      if t > now - 30.0]
            if not window:
                return 0.0
            total = sum(n for _t, n in window)
            span = min(30.0, max(5.0, now - window[0][0]))
            return total / span

    def _activity_posts_per_second(
            self, now: float) -> float:
        """Recent new-post arrival rate (accepted-post rate as a
        last resort). 0 only when no post activity in 30s."""
        with self._activity_lock:
            if not self._last_post_activity_at \
                    or now - self._last_post_activity_at > 30.0:
                return 0.0
            for events in (self._recent_new_post_events,
                           self._recent_accepted_post_events):
                window = [(t, n) for t, n in events
                          if t > now - 30.0]
                if window:
                    total = sum(n for _t, n in window)
                    # Smooth bursts over at least 5s; a full 30s
                    # of history divides by 30.
                    span = min(30.0, max(
                        5.0, now - window[0][0]))
                    return total / span
        return 0.0

    def _maybe_sample_live_posts(self) -> None:
        """Sample live total at most ~1/s on scrape/flush activity,
        so the rate moves between worker samples and a flush
        clearing the buffer never leaves a stale flat sample."""
        now = time.monotonic()
        with self._posts_count_lock:
            last = (self._posts_count_samples[-1][0]
                    if self._posts_count_samples else 0.0)
        if now - last >= 1.0:
            self._sample_live_posts()

    def _sample_live_posts(self) -> None:
        """Record live total (last real COUNT + buffered new)
        for posts/sec. Pure in-memory: NO Turso reads. A real
        COUNT(*) over ~1M posts every 15s burned the free
        500M rows-read/month quota in about a day."""
        with self._posts_count_lock:
            total = self._posts_count_total
        if total is None:
            return
        live, _new, _buf = self._live_posts_total(total)
        if live is None:
            return
        with self._posts_count_lock:
            self._record_posts_count_sample(time.monotonic(), live)

    def _posts_count_worker(self) -> None:
        # NO periodic COUNT(*)/MAX(id) reads at all (Turso quota).
        # Per-category incremental counter only: seeded baseline +
        # new posts counted as they flush, sampled in-memory every
        # 2s for posts/sec (pure in-memory, no Turso reads). Real
        # COUNT only on admin recount.
        self._load_posts_count_state()
        ticks = 0
        while not self._posts_count_stop.is_set():
            try:
                self._sample_live_posts()
                ticks += 1
                if ticks % 15 == 0 and self.buffering_enabled:
                    # Keep live total exact: buffered duplicates
                    # verified out within ~30s, so /api/posts-count
                    # matches admin total incl. pending/buffered.
                    self._verify_buffered_posts()
            except Exception:
                pass
            if self._posts_count_stop.wait(2.0):
                break

    @staticmethod
    def _count_value(rows) -> int:
        if not rows:
            return 0
        row = rows[0] or {}
        for key in ("n", "posts", "count", "COUNT(*)"):
            if key in row:
                return int(row[key] or 0)
        return int(next(iter(row.values()), 0) or 0)

    def _count_posts_on(self, client) -> int:
        if client is None:  # local SQLite
            with self._lock:
                if self._sqlite is None:
                    raise RuntimeError("database is closed")
                cur = self._sqlite.execute(
                    "SELECT COUNT(*) AS n FROM posts")
                row = cur.fetchone()
                return int(row["n"] if row is not None else 0)
        rows = client.pipeline(
            [("SELECT COUNT(*) AS n FROM posts", [])])[0]
        return self._count_value(rows)

    def _buffered_post_ids(self) -> set:
        with self._buffer_lock:
            return set(self._buf_posts) | set(self._inflight_post_ids)

    def _verify_buffered_posts(self) -> None:
        """Mark buffered post IDs that already exist in the active
        DB, so the live total never double-counts re-scrapes.
        Chunked PK lookups; failures leave IDs unverified (counted
        as new, retried next refresh)."""
        buffered = self._buffered_post_ids()
        with self._buffer_lock:
            self._buffered_existing_post_ids &= buffered
            self._buffered_unverified_post_ids &= buffered
            todo = [pid for pid in self._buffered_unverified_post_ids
                    if pid not in self._buffered_existing_post_ids]
        for start in range(0, len(todo), 500):
            chunk = todo[start:start + 500]
            placeholders = ",".join("?" * len(chunk))
            sql = f"SELECT id FROM posts WHERE id IN ({placeholders})"
            try:
                if self._parallel_secondaries:
                    found = set()
                    for _i, rows in self._query_all_shards(
                            sql, list(chunk)):
                        found |= {row["id"] for row in rows or []}
                elif self.turso is not None:
                    rows = self.turso.pipeline([(sql, list(chunk))])[0]
                    found = {row["id"] for row in rows or []}
                elif self._sqlite is not None:
                    with self._lock:
                        cur = self._sqlite.execute(sql, list(chunk))
                        found = {row["id"] for row in cur.fetchall()}
                else:
                    return
            except Exception:
                return  # keep unverified; retry next refresh
            with self._buffer_lock:
                self._buffered_existing_post_ids |= found
                self._buffered_unverified_post_ids -= set(chunk)

    def _live_posts_total(self, db_total):
        """(live_total, buffered_new, buffered_total): DB total
        plus buffered/in-flight posts not already in the DB,
        held at a high-water mark so a flush (buffer empties
        before the next DB count) never makes it dip."""
        if db_total is None:
            return None, 0, 0
        buffered = self._buffered_post_ids()
        with self._buffer_lock:
            existing = self._buffered_existing_post_ids & buffered
        try:
            counted = set(self._counted_post_ids)
        except RuntimeError:
            counted = set()
        # Already-counted duplicates buffered again must not
        # inflate live total / pin the high-water mark (that made
        # posts/sec read 0 after a flush cleared the buffer).
        buffered_new = len(buffered - existing - counted)
        live = int(db_total) + buffered_new
        if self._live_posts_high_water is None or \
                live > self._live_posts_high_water:
            self._live_posts_high_water = live
        elif live < self._live_posts_high_water - max(
                1000, self._live_posts_high_water // 20):
            # Genuine large drop (DB emptied / account switch):
            # follow it down instead of pinning a stale total.
            self._live_posts_high_water = live
        return self._live_posts_high_water, buffered_new, len(buffered)

    def refresh_posts_count(self) -> dict:
        """Count posts on every account now; cache total + breakdown.

        Accounts are queried in parallel (one slow/down account must
        not delay the rest). An account with no posts table yet
        (secondary never rolled onto) counts as 0. Any other failure
        keeps that account's last good count and marks stale."""
        with self._posts_count_refresh_lock:
            if self.buffering_enabled:
                self._verify_buffered_posts()
            clients = list(self._turso_clients) if self.turso else [None]
            if self.turso and self.turso not in clients:
                # Active client replaced (tests / manual wiring):
                # count that one rather than stale configured clients.
                clients = [self.turso]
            with self._posts_count_lock:
                previous = {entry["account"]: entry
                            for entry in self._posts_count_per_account}

            def count_one(index_client):
                index, client = index_client
                account = index + 1
                try:
                    return account, self._count_posts_on(client), ""
                except Exception as exc:
                    if "no such table" in str(exc).lower():
                        return account, 0, ""
                    return account, None, self._sanitise_rollover_reason(
                        str(exc))

            indexed = list(enumerate(clients))
            if len(indexed) > 1:
                with concurrent.futures.ThreadPoolExecutor(
                        max_workers=min(len(indexed), 8),
                        thread_name_prefix="posts-count") as pool:
                    results = list(pool.map(count_one, indexed))
            else:
                results = [count_one(indexed[0])] if indexed else []

            now = utcnow()
            per_account = []
            errors = []
            any_success = False
            for account, count, error in results:
                old = previous.get(account, {})
                if count is None:
                    errors.append(f"account {account}: {error}")
                    per_account.append({
                        "account": account,
                        "posts": int(old.get("posts") or 0),
                        "active": bool(self.turso) and account - 1
                        == self._turso_active_index,
                        "ok": False, "stale": True,
                        "updated_at": old.get("updated_at", ""),
                        "error": error,
                    })
                else:
                    any_success = True
                    per_account.append({
                        "account": account,
                        "posts": int(count),
                        "active": bool(self.turso) and account - 1
                        == self._turso_active_index,
                        "ok": True, "stale": False,
                        "updated_at": now, "error": "",
                    })
            with self._posts_count_lock:
                self._posts_count_per_account = per_account
                self._posts_count_total = sum(
                    entry["posts"] for entry in per_account)
                if any_success and not errors:
                    self._normalize_by_category_locked(
                        self._posts_count_total)
                self._posts_count_stale = bool(errors)
                self._posts_count_error = "; ".join(errors)[:500]
                if any_success:
                    self._posts_count_updated_at = now
                    self._posts_count_updated_monotonic = \
                        time.monotonic()
                    if not errors:
                        # Sample the LIVE total (DB + buffered new)
                        # for the rolling posts/sec rate: with a
                        # 10-minute flush the DB total alone is
                        # frozen between flushes (rate 0 while
                        # scraping at full speed). A partial total
                        # (some account failed) would fake a
                        # drop/spike, so it is never sampled.
                        live_total, _new, _buf = \
                            self._live_posts_total(
                                self._posts_count_total)
                        # A clean recount is authoritative: follow
                        # it even if a seed pinned the high-water.
                        self._live_posts_high_water = live_total
                        self._posts_count_authoritative = True
                        self._record_posts_count_sample(
                            self._posts_count_updated_monotonic,
                            live_total)
            if any_success and not errors:
                self._persist_posts_count_state()
        return self.posts_count_status()

    # Rolling window for the indexed posts/sec rate.
    POSTS_PER_SECOND_WINDOW = 60.0

    def _record_posts_count_sample(
            self, at: float, total: int) -> None:
        """Append a (time, total) sample. Caller holds the lock.

        A decreasing total (DB emptied, account switch) resets the
        history so the rate never goes negative or spikes."""
        samples = self._posts_count_samples
        if samples and total - samples[-1][1] > 10000:
            samples.clear()  # seed/switch jump, not a real rate
        if samples and total < samples[-1][1]:
            if samples[-1][1] - total > max(
                    1000, samples[-1][1] // 20):
                samples.clear()  # DB emptied / account switch
            else:
                total = samples[-1][1]  # duplicate correction dip
        if samples and at <= samples[-1][0]:
            samples[-1] = (samples[-1][0], total)
        else:
            samples.append((at, total))
        # Keep the window plus one boundary sample before it (for
        # interpolation), capped so a fast refresh cannot grow RAM.
        cutoff = at - self.POSTS_PER_SECOND_WINDOW
        while len(samples) > 2 and samples[1][0] <= cutoff:
            samples.pop(0)
        del samples[:-1000]

    def posts_per_second(
            self, window: float = POSTS_PER_SECOND_WINDOW,
            now: float | None = None) -> float | None:
        """Real new unique posts/sec (0 when none, incl. enumeration).

        Primary: live-total delta (DB counter + buffered new,
        high-water held) over rolling 60s and recent 15s windows,
        with a virtual current point sampled at call time.
        Fallback: recent new-post arrival timestamps (then
        accepted-post activity) when the delta is flat/stale --
        e.g. a flush just cleared the buffer, duplicates pinned
        the high-water mark, or samples are still sparse. Returns
        None only before any sample/activity; 0 only when there
        has been no post activity for 30s+ and samples are stale.
        """
        now = time.monotonic() if now is None else now
        with self._posts_count_lock:
            samples = list(self._posts_count_samples)
            db_total = self._posts_count_total
        if db_total is not None:
            live_total, _new, _buf = self._live_posts_total(db_total)
            if live_total is not None:
                if not samples:
                    samples = [(now, live_total)]
                    with self._posts_count_lock:
                        if not self._posts_count_samples:
                            self._record_posts_count_sample(
                                now, live_total)
                elif now > samples[-1][0]:
                    # Always append the virtual point (even flat):
                    # a rising live total must show immediately,
                    # not wait for the next worker sample.
                    samples.append(
                        (now, max(live_total, samples[-1][1])
                         if live_total >= samples[-1][1] - max(
                             1000, samples[-1][1] // 20)
                         else live_total))
        activity = self._activity_posts_per_second(now)
        if len(samples) < 2:
            return activity if activity > 0 else None
        latest_at, latest_total = samples[-1]
        stale = now - latest_at > max(
            30.0, 2 * self.posts_count_refresh_seconds)
        if stale:
            return activity if activity > 0 else 0.0

        def rate_over(win: float) -> float | None:
            start = latest_at - win
            if samples[0][0] >= start:
                base_at, base_total = samples[0]
            else:
                base_at, base_total = start, float(latest_total)
                for (t0, c0), (t1, c1) in zip(samples, samples[1:]):
                    if t0 <= start <= t1:
                        base_total = c0 if t1 == t0 else \
                            c0 + (c1 - c0) * (start - t0) / (t1 - t0)
                        break
            span = latest_at - base_at
            if span < 1.0:
                return None
            return max(0.0, (latest_total - base_total) / span)

        rates = [r for r in (rate_over(window),
                             rate_over(min(15.0, window)))
                 if r is not None]
        rate = max(rates) if rates else None
        if rate is None:
            return activity if activity > 0 else None
        if rate <= 0 and activity > 0:
            return activity
        return rate

    def posts_count_status(
            self, refresh_if_missing: bool = False) -> dict:
        """Cached all-accounts posts total + per-account breakdown.

        Never queries on the request path once a value exists: the
        background thread refreshes every
        POSTS_COUNT_REFRESH_SECONDS. Only the very first call (no
        cached value yet) refreshes synchronously."""
        with self._posts_count_lock:
            missing = self._posts_count_total is None
        if not self._closed:
            self._start_posts_count_refresher()
        self._start_jsonpad_sync()
        with self._posts_count_lock:
            total = self._posts_count_total
            per_account = [dict(entry) for entry
                           in self._posts_count_per_account]
            updated_at = self._posts_count_updated_at
            updated_mono = self._posts_count_updated_monotonic
            error = self._posts_count_error
            stale = self._posts_count_stale
        db_total = total
        total, buffered_new, buffered_total = \
            self._live_posts_total(db_total)
        if total is None:
            stale = True
        elif self.posts_count_refresh_seconds > 0 and updated_mono:
            # No successful refresh for >2 intervals: stale even if
            # the last attempt has not reported an error yet.
            if time.monotonic() - updated_mono > max(
                    30.0, 2 * self.posts_count_refresh_seconds):
                stale = True
        return {
            "total": total,
            "posts": total,
            "db_total": db_total,
            "buffered_new_posts": buffered_new,
            "buffered_posts": buffered_total,
            "per_account": per_account,
            "accounts": len(per_account),
            "updated_at": updated_at,
            "stale": stale,
            "error": error,
            "refresh_seconds": self.posts_count_refresh_seconds,
            "approximate": self._posts_count_seeded,
            "seeded": self._posts_count_seeded,
            "estimate_method": "per_category_incremental",
            "by_category": {
                **dict(self._posts_by_category),
                **({"buffered": buffered_new}
                   if buffered_new else {})},
            "jsonpad": self._jsonpad_status(),
            "posts_per_second": self.posts_per_second(),
        }

    @staticmethod
    def _is_turso_limit_error(exc: BaseException) -> bool:
        """Quota/limit errors worth rolling over for: storage, rows
        read/written, requests, plan/billing limits, 429 rate/quota
        limits, and 403s whose message says limit/quota (a plain 403
        auth failure must NOT switch accounts)."""
        text = str(exc).lower()
        if "turso http 429" in text or "too many requests" in text \
                or "rate limit" in text or "rate-limit" in text:
            return True
        patterns = (
            r"quota", r"limit (?:exceeded|reached|hit)",
            r"exceeded[^.]{0,40}limit", r"storage[^.]{0,30}(?:limit|full|exceeded)",
            r"database (?:is )?full", r"disk full", r"no space left",
            r"rows? (?:read|written|write)[^.]{0,30}limit",
            r"request[^.]{0,30}limit", r"monthly[^.]{0,30}limit",
            r"usage[^.]{0,30}limit", r"plan[^.]{0,30}limit",
            r"billing", r"subscription[^.]{0,30}(?:limit|expired|inactive)",
            r"account[^.]{0,30}(?:suspended|limit)",
            # Turso quota block (seen live 2026-12-14, rows-read
            # quota exhausted): "Operation was blocked: SQL read
            # operations are forbidden (reads are blocked, do you
            # need to upgrade your plan?)". Write variant likewise.
            r"operation was blocked",
            r"(?:read|write) operations? (?:are )?forbidden",
            r"(?:reads?|writes?) are blocked",
            r"upgrade your plan",
        )
        if any(re.search(pattern, text) for pattern in patterns):
            return True
        if "turso http 403" in text and (
                "limit" in text or "quota" in text
                or "storage" in text or "rows" in text
                or "requests" in text):
            return True
        return False

    @staticmethod
    def _is_turso_auth_error(exc: BaseException) -> bool:
        """Bad/mismatched URL+token pair for THIS account: the
        token belongs to another database/org, was rotated, or
        the database is gone. Live 2026-12-14: HTTP 404
        {"error":"auth role not found: <uuid>"} crash-looped
        scraper_ui init_schema. Such an account will never work
        as configured, so mark it bad and try the next one
        instead of dying / retrying it forever."""
        text = str(exc).lower()
        if "auth role not found" in text or "role not found" in text:
            return True
        if "turso http 401" in text or "turso http 404" in text:
            return True
        return any(fragment in text for fragment in (
            "unauthorized", "invalid token", "invalid auth",
            "authentication failed", "auth failed",
            "database not found", "no such database",
            "token is expired", "expired token"))

    @classmethod
    def _is_turso_account_error(cls, exc: BaseException) -> bool:
        """Account unusable as configured (quota/limit OR bad
        auth pair): mark it, skip it, try the next account."""
        return cls._is_turso_limit_error(exc) \
            or cls._is_turso_auth_error(exc)

    def _turso_rollover_state_file(self) -> str:
        configured = str(getattr(
            self.config, "turso_rollover_state_path", "") or "").strip()
        if configured:
            return configured
        base = str(getattr(self.config, "database_path", "")
                   or "data/forum-index.db")
        return base + ".turso-rollover.json"

    def _load_turso_rollover_state(self) -> None:
        try:
            with open(self._turso_rollover_state_file(),
                      encoding="utf-8") as handle:
                state = json.load(handle)
            index = int(state.get("active_index", 0))
        except Exception:
            return
        if 0 <= index < len(self._turso_clients):
            self._turso_active_index = index
            self._turso_switch_reason = str(
                state.get("switch_reason", ""))[:300]
            self._turso_switched_at = str(state.get("switched_at", ""))
            self._turso_state_loaded = True

    def _persist_turso_rollover_state(self) -> None:
        """Best-effort local record; the DB marker is the backup for
        hosts without a persistent disk."""
        path = self._turso_rollover_state_file()
        try:
            directory = os.path.dirname(os.path.abspath(path))
            os.makedirs(directory, exist_ok=True)
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as handle:
                json.dump({
                    "active_index": self._turso_active_index,
                    "switch_reason": self._turso_switch_reason,
                    "switched_at": self._turso_switched_at,
                }, handle)
            os.replace(tmp, path)
            self._turso_state_loaded = True
        except OSError:
            pass

    def _sanitise_rollover_reason(self, text: str) -> str:
        reason = str(text)
        for client in self._turso_clients:
            token = getattr(client, "token", "")
            if token:
                reason = reason.replace(token, "[redacted]")
        return reason[:300]

    def _initialise_turso_client(self, client) -> None:
        """Create schema (+migration) on a rollover candidate and
        record the rollover marker there, before it becomes active.
        Direct pipelines: no semaphore, no nested rollover."""
        for i in range(0, len(SCHEMA), 25):
            client.pipeline([(sql, []) for sql in SCHEMA[i:i + 25]])
        try:
            cols = {row.get("name") for row in client.pipeline(
                [("PRAGMA table_info(posts)", [])])[0]}
        except Exception:
            cols = set()
        if "body_bbcode" not in cols:
            try:
                client.pipeline([(
                    "ALTER TABLE posts ADD COLUMN "
                    "body_bbcode TEXT DEFAULT ''", [])])
            except Exception as exc:
                if "duplicate" not in str(exc).lower():
                    raise

    def _switch_turso_account(self, failed_index: int,
                              exc: BaseException) -> bool:
        """Move to the next account after a limit error on
        ``failed_index``. Concurrent failures on the same account
        switch once; the rest retry on the new active account.
        Candidates that fail (limit, bad token, down) are skipped.
        Returns False when no account remains."""
        with self._turso_switch_lock:
            if self._turso_active_index != failed_index:
                return True  # another thread already switched
            kind = ("limit" if self._is_turso_limit_error(exc)
                    else "bad auth pair")
            reason = self._sanitise_rollover_reason(
                f"account {failed_index + 1} {kind}: {exc}")
            self._mark_shard_limited(failed_index, exc)
            last_error: Exception | None = None
            self._turso_failed_at = getattr(
                self, "_turso_failed_at", {})
            self._turso_failed_at[failed_index] = time.monotonic()
            order = [i for i in range(len(self._turso_clients))
                     if i != failed_index]
            order.sort(key=lambda i: (
                (i - failed_index) % len(self._turso_clients)))
            for index in order:
                if time.monotonic() - self._turso_failed_at.get(
                        index, -1e18) < 3600:
                    continue  # recently failed; cycle later
                if self._turso_limited_until.get(index, 0) \
                        > time.monotonic():
                    continue  # marked limited/bad; skip
                client = self._turso_clients[index]
                switched_at = utcnow()
                try:
                    self._initialise_turso_client(client)
                    client.pipeline([(
                        "INSERT INTO scrape_state (key, value, "
                        "updated_at) VALUES (?, ?, ?), (?, ?, ?), "
                        "(?, ?, ?) ON CONFLICT(key) DO UPDATE SET "
                        "value=excluded.value, "
                        "updated_at=excluded.updated_at",
                        [_ROLLOVER_INDEX_KEY, str(index), switched_at,
                         _ROLLOVER_REASON_KEY, reason, switched_at,
                         _ROLLOVER_AT_KEY, switched_at, switched_at])])
                except Exception as candidate_exc:
                    last_error = candidate_exc
                    if self._is_turso_account_error(candidate_exc):
                        self._mark_shard_limited(
                            index, candidate_exc)
                    continue
                self._turso_active_index = index
                self.turso = client
                self._turso_switch_reason = reason
                self._turso_switched_at = switched_at
                self._turso_last_switch_error = ""
                # Carry the per-category counter/total over to the
                # new account untouched (no COUNT reads); scraping
                # and flushing continue there incrementally.
                with self._posts_count_lock:
                    for entry in self._posts_count_per_account:
                        entry["active"] = (
                            entry.get("account") == index + 1)
                self._persist_posts_count_state()
                self._fts_available = None
                self._fts_error = ""
                self._persist_turso_rollover_state()
                print(f"Turso rollover: switched to account "
                      f"{index + 1}/{len(self._turso_clients)} "
                      f"({reason})")
                # FTS on the new account, best-effort; suppress
                # nested rollover so a limit here surfaces on the
                # next real read/write instead of recursing.
                self._turso_local.suppress_rollover = True
                try:
                    self._init_fts()
                except Exception:
                    pass
                finally:
                    self._turso_local.suppress_rollover = False
                return True
            if last_error is not None:
                self._turso_last_switch_error = \
                    self._sanitise_rollover_reason(str(last_error))
            return False

    def _pipeline_with_rollover(self, statements):
        """One pipeline on the active account; on a quota/limit
        error switch to the next account and retry the SAME
        statements there (reads and upsert/DDL writes are
        idempotent, as the existing split/retry already assumes)."""
        if self._parallel_secondaries:
            # Generic read/write on any available secondary; a
            # limit marks it skipped and retries on the next.
            order = self._available_shard_indices()
            order.sort(key=lambda i: i != self._turso_active_index)
            last_exc = None
            for index in order:
                try:
                    result = self._turso_clients[index].pipeline(
                        statements)
                    self._turso_active_index = index
                    self.turso = self._turso_clients[index]
                    return result
                except Exception as exc:
                    last_exc = exc
                    if not self._is_turso_account_error(exc):
                        raise
                    self._mark_shard_limited(index, exc)
            raise last_exc
        while True:
            client = self.turso
            index = self._turso_active_index
            try:
                return client.pipeline(statements)
            except Exception as exc:
                if getattr(self._turso_local,
                           "suppress_rollover", False) \
                        or not self._turso_rollover \
                        or len(self._turso_clients) <= 1 \
                        or not self._is_turso_account_error(exc):
                    raise
                if not self._switch_turso_account(index, exc):
                    raise
                # Retry on the new active account.

    def _restore_turso_rollover_marker(self) -> None:
        """No local state file (e.g. Render redeploy): probe each
        account's scrape_state marker and resume on the highest
        rolled-over account instead of the exhausted primary."""
        if not self._turso_rollover \
                or len(self._turso_clients) <= 1 \
                or self._turso_active_index != 0 \
                or self._turso_state_loaded:
            return
        best: tuple[int, str, str] | None = None
        for index, client in enumerate(self._turso_clients):
            try:
                rows = client.pipeline([(
                    "SELECT key, value FROM scrape_state WHERE key "
                    "IN (?, ?, ?)",
                    [_ROLLOVER_INDEX_KEY, _ROLLOVER_REASON_KEY,
                     _ROLLOVER_AT_KEY])])[0]
            except Exception:
                continue  # no schema yet / quota / down: no marker
            values = {row.get("key"): row.get("value") for row in rows}
            try:
                marker = int(values.get(_ROLLOVER_INDEX_KEY, ""))
            except (TypeError, ValueError):
                continue
            if marker == index and index > 0:
                best = (index,
                        str(values.get(_ROLLOVER_REASON_KEY, ""))[:300],
                        str(values.get(_ROLLOVER_AT_KEY, "")))
        if best is not None:
            index, reason, switched_at = best
            self._turso_active_index = index
            self.turso = self._turso_clients[index]
            self._turso_switch_reason = reason
            self._turso_switched_at = switched_at
            self._persist_turso_rollover_state()

    # -- write buffer ----------------------------------------------------
    # Fields a later scrape may legitimately leave empty; the buffered
    # merge preserves the earlier non-empty value, mirroring the CASE
    # clauses in the SQL upserts below.
    _PRESERVE = {
        "categories": ("description", "group_name", "last_post_at",
                       "last_post_by"),
        "topics": ("category_id", "title", "author"),
        "posts": ("category_id", "author", "body_text", "body_bbcode",
                  "created_at"),
    }

    @staticmethod
    def _row_bytes(row: dict) -> int:
        return 128 + sum(
            len(str(value).encode("utf-8", "ignore")) + 32
            for value in row.values())

    def _buffer_table(self, table: str) -> dict:
        return {"categories": self._buf_categories,
                "topics": self._buf_topics,
                "posts": self._buf_posts}[table]

    def _buffered_count_locked(self) -> int:
        return (len(self._buf_categories) + len(self._buf_topics)
                + len(self._buf_posts) + len(self._buf_states))

    def _buffer_add(self, table: str, rows: Iterable[dict]) -> int:
        """Buffer rows deduped by ID (last scrape wins). Returns the
        number of distinct IDs accepted. Wakes the async flush
        worker only when the 100MB byte cap is hit (no row cap);
        never flushes or waits here (that stalled every writer,
        filled the write queue and collapsed the fetch rate when a
        flush timed out)."""
        rows = list(rows)
        if not rows:
            return 0
        if not self.buffering_enabled:
            result = {"categories": self._write_categories,
                      "topics": self._write_topics,
                      "posts": self._write_posts}[table](rows)
            if table == "posts":
                self._increment_posts_counter(rows, note_activity=True)
                self._maybe_sample_live_posts()
            return result
        accepted: set = set()
        new_candidates: set = set()
        with self._buffer_lock:
            buffer = self._buffer_table(table)
            sizes = self._buf_sizes[table]
            preserve = self._PRESERVE[table]
            for row in rows:
                row = dict(row)
                key = row["id"]
                accepted.add(key)
                old = buffer.get(key)
                if old is not None:
                    merged = dict(old)
                    for field, value in row.items():
                        if field in preserve and value in ("", None, 0) \
                                and old.get(field) not in ("", None, 0):
                            continue
                        merged[field] = value
                    row = merged
                    self._buffer_bytes -= sizes.get(key, 0)
                if table == "posts" and old is None and key not in \
                        self._buffered_existing_post_ids:
                    self._buffered_unverified_post_ids.add(key)
                    if key not in self._counted_post_ids:
                        new_candidates.add(key)
                buffer[key] = row
                sizes[key] = self._row_bytes(row)
                self._buffer_bytes += sizes[key]
                self._buffer_seq += 1
                self._buf_seqs[table][key] = self._buffer_seq
            over_cap = self._buffer_bytes >= self.buffer_max_bytes
            extreme = self._buffer_bytes >= self.buffer_max_bytes * 8
        # Never flush in the writer thread: just wake the async flush
        # worker on a byte-cap hit. Otherwise rows sit buffered until
        # the 10-minute timer or an admin Flush now; fetchers/writers
        # keep going however slow/failing Turso is. Only at 8x cap
        # (flushes failing for a long time) does a writer pause
        # briefly -- bounded RAM backpressure, not flush execution.
        if over_cap:
            self._flush_wake.set()
        if extreme:
            time.sleep(0.1)
        if table == "posts":
            # PPS activity + frequent live sampling (throttled).
            self._note_post_activity(len(new_candidates),
                                     len(accepted))
            self._maybe_sample_live_posts()
        elif table == "topics":
            self.note_topic_activity(len(accepted))
        return len(accepted)

    def _buffer_add_states(self, states: dict[str, str]) -> None:
        if not states:
            return
        if not self.buffering_enabled:
            self._write_states(states)
            return
        with self._buffer_lock:
            sizes = self._buf_sizes["states"]
            for key, value in states.items():
                self._buffer_bytes -= sizes.get(key, 0)
                self._buf_states[key] = value
                sizes[key] = len(key.encode()) + len(
                    str(value).encode()) + 64
                self._buffer_bytes += sizes[key]
                self._buffer_seq += 1
                self._buf_state_seqs[key] = self._buffer_seq
            over_cap = self._buffer_bytes >= self.buffer_max_bytes
        if over_cap:
            self._flush_wake.set()

    def buffer_approx_bytes(self) -> int:
        """Cheap buffer size for prefetch backpressure checks."""
        with self._buffer_lock:
            return self._buffer_bytes

    def flush_buffer(self, reason: str = "manual",
                     max_rows: int | None = None,
                     wait_timeout: float | None = None) -> dict:
        """Write buffered rows/states to the DB, keeping progress.

        max_rows=None (admin/pause/shutdown/direct-write) drains the
        whole buffer. A sliced flush (timer/cap/admin) takes at most
        max_rows oldest rows and leaves the rest buffered; the worker
        immediately takes the next slice (timer/admin until empty,
        cap until back under the byte cap), so no single flush
        monopolises the flush lock or Turso while fetchers scrape.
        wait_timeout bounds waiting for the flush lock (None = wait
        forever); on timeout this returns current stats at once --
        the in-progress flush is already draining the buffer.

        Partial failure: tables/chunks that committed stay committed
        (and count in flush_count/flushed_rows_total); only failed
        rows merge back (newer buffered rows win) and the first error
        propagates. Checkpoints are written only when every row in
        the slice committed AND no rows remain buffered, so a cursor
        can never persist ahead of the rows it covers. A failed flush
        retries via the timer in ~10s, not a full interval later.
        Returns buffer stats after the flush."""
        if not self.buffering_enabled:
            return self.buffer_stats()
        if wait_timeout is None:
            self._flush_lock.acquire()
        elif not self._flush_lock.acquire(timeout=max(0.0, wait_timeout)):
            return self.buffer_stats()  # another flush is draining
        try:
            return self._flush_locked(reason, max_rows)
        finally:
            self._flush_lock.release()

    def request_flush_async(self, reason: str = "admin",
                            max_rows: int | None = None) -> dict:
        """Queue a flush on the async worker; return stats at once.

        max_rows=None drains the whole buffer slice by slice on the
        worker thread. Progress is visible in buffer_stats
        ["flush_progress"]; nothing here blocks on Turso.
        """
        if not self.buffering_enabled:
            return {**self.buffer_stats(), "flush_queued": False}
        with self._flush_requests_lock:
            self._flush_requests.append((reason, max_rows))
        self._flush_wake.set()
        return {**self.buffer_stats(), "flush_queued": True}

    def _pop_flush_request(self):
        with self._flush_requests_lock:
            if self._flush_requests:
                return self._flush_requests.pop(0)
        return None

    def _flush_progress_update(self, **fields) -> None:
        with self._buffer_lock:
            self._flush_progress.update(fields)
            attempted = self._flush_progress["attempted_rows"]
            done = (self._flush_progress["committed_rows"]
                    + self._flush_progress["failed_rows"])
            self._flush_progress["percent"] = (
                round(100.0 * min(done, attempted) / attempted, 1)
                if attempted else 100.0)
            if self._flush_progress_started:
                self._flush_progress["elapsed_seconds"] = round(
                    time.monotonic() - self._flush_progress_started, 1)


    @staticmethod
    def _call_writer(writer, rows, progress):
        """Call a table writer; tolerate test doubles without the
        progress kwarg."""
        try:
            params = inspect.signature(writer).parameters
        except (TypeError, ValueError):
            params = {}
        if "progress" in params:
            return writer(rows, progress=progress)
        return writer(rows)

    def _flush_locked(self, reason: str,
                      max_rows: int | None) -> dict:
        budget = None if max_rows is None else max(0, int(max_rows))
        with self._buffer_lock:
            snapshot: dict[str, dict] = {}
            for table in ("categories", "topics", "posts"):
                buffer = self._buffer_table(table)
                sizes = self._buf_sizes[table]
                keys = list(buffer)
                if budget is not None:
                    keys = keys[:budget]
                    budget -= len(keys)
                snapshot[table] = {}
                for key in keys:
                    snapshot[table][key] = buffer.pop(key)
                    self._buffer_bytes -= sizes.pop(key, 0)
                    self._buf_seqs[table].pop(key, None)
            # Checkpoints whose covered rows are all committed or in
            # this slice ride along even with a backlog remaining:
            # a state is safe when its seq is below the oldest row
            # still buffered. (States are only written if the slice
            # commits without failures -- see held_states below.)
            # Previously states waited for a fully empty buffer,
            # which never happens when flush is slower than scrape,
            # so cursors never persisted and restarts re-scraped
            # already-indexed posts as duplicates.
            remaining_seqs = [
                seq for table in ("categories", "topics", "posts")
                for seq in self._buf_seqs[table].values()]
            oldest_remaining = (min(remaining_seqs)
                                if remaining_seqs else None)
            states: dict[str, str] = {}
            state_seqs: dict[str, int] = {}
            for key in list(self._buf_states):
                seq = self._buf_state_seqs.get(key, 0)
                if oldest_remaining is not None \
                        and seq >= oldest_remaining:
                    continue
                if len(states) >= 1000:
                    break
                states[key] = self._buf_states.pop(key)
                state_seqs[key] = self._buf_state_seqs.pop(key, seq)
                self._buffer_bytes -= self._buf_sizes[
                    "states"].pop(key, 0)
            self._inflight_post_ids = set(snapshot["posts"])
            self._flushing = True
        attempted = (sum(len(snap) for snap in snapshot.values())
                     + len(states))
        if attempted == 0:
            with self._buffer_lock:
                self._inflight_post_ids = set()
                self._flushing = False
            return self.buffer_stats()
        self._flush_progress_started = time.monotonic()
        self._flush_progress_update(
            active=True, reason=reason, started_at=utcnow(),
            attempted_rows=attempted, committed_rows=0,
            failed_rows=0, percent=0.0, elapsed_seconds=0.0)

        def progress(rows_done: int) -> None:
            with self._buffer_lock:
                current = self._flush_progress["committed_rows"]
            self._flush_progress_update(
                committed_rows=current + rows_done)
        failures: list[tuple[str, dict, BaseException]] = []
        committed = attempted
        writers = (("categories", self._write_categories),
                   ("topics", self._write_topics),
                   ("posts", self._write_posts))
        # Tables flush in PARALLEL (pipeline semaphore still caps
        # total in-flight Turso pipelines); sequentially, a slow
        # topics pipeline delayed posts behind it every slice.
        active = [(table, writer, snapshot[table])
                  for table, writer in writers if snapshot[table]]
        if len(active) == 1:
            table, writer, snap = active[0]
            try:
                self._call_writer(writer, list(snap.values()), progress)
            except BaseException as exc:
                failures.append((table, snap, exc))
                committed -= len(self._failed_keys(exc, snap))
        elif active:
            with concurrent.futures.ThreadPoolExecutor(
                    max_workers=len(active),
                    thread_name_prefix="db-flush-table") as pool:
                futures = {
                    pool.submit(self._call_writer, writer,
                                list(snap.values()),
                                progress): (table, snap)
                    for table, writer, snap in active}
                for future in concurrent.futures.as_completed(futures):
                    table, snap = futures[future]
                    try:
                        future.result()
                    except BaseException as exc:
                        failures.append((table, snap, exc))
                        committed -= len(self._failed_keys(exc, snap))
        # Incremental counter FIRST: committed posts move from
        # buffered into the total (failed keys stay buffered,
        # uncounted), so the counter state persisted below already
        # includes this slice -- previously it lagged one slice
        # and a redeploy restored a stale (lower) total.
        failed_post_keys = set()
        for table, snap, exc in failures:
            if table == "posts":
                failed_post_keys |= set(self._failed_keys(exc, snap))
        self._increment_posts_counter(
            [row for key, row in snapshot["posts"].items()
             if key not in failed_post_keys])
        # Sample immediately after the flush slice commits so PPS
        # never goes stale-zero when the buffer clears.
        self._sample_live_posts()
        if not failures:
            # Persist counter in scrape_state on the active
            # (rollover) account, write-only with this flush.
            states[self._POSTS_COUNTER_KEY] = \
                self._counter_state_json()
            try:
                self._call_writer(self._write_states, states, progress)
            except BaseException as exc:
                failures.append(("states", states, exc))
                committed -= len(self._failed_keys(exc, states))
        held_states = states if failures else {}
        if held_states:
            # Held, not failed: checkpoints must not persist ahead
            # of the rows that just failed. Merge back unattempted.
            committed -= len(held_states)
        with self._buffer_lock:
            for table, snap, exc in failures:
                if table == "states":
                    keys = self._failed_keys(exc, snap)
                    for key in keys:
                        if key not in self._buf_states:
                            self._buf_states[key] = snap[key]
                            size = len(key.encode()) + len(
                                str(snap[key]).encode()) + 64
                            self._buf_sizes["states"][key] = size
                            self._buffer_bytes += size
                            self._buf_state_seqs[key] = \
                                state_seqs.get(key, 0)
                    continue
                buffer = self._buffer_table(table)
                sizes = self._buf_sizes[table]
                for key in self._failed_keys(exc, snap):
                    if key not in buffer:
                        buffer[key] = snap[key]
                        if table == "posts" and key not in \
                                self._buffered_existing_post_ids:
                            self._buffered_unverified_post_ids.add(key)
                        sizes[key] = self._row_bytes(snap[key])
                        self._buffer_bytes += sizes[key]
                        # Seq 0: oldest possible, so no checkpoint
                        # persists ahead of this uncommitted row.
                        self._buf_seqs[table][key] = 0
            for key, value in held_states.items():
                if key not in self._buf_states:
                    self._buf_states[key] = value
                    size = len(key.encode()) + len(
                        str(value).encode()) + 64
                    self._buf_sizes["states"][key] = size
                    self._buffer_bytes += size
                    self._buf_state_seqs[key] = state_seqs.get(key, 0)
            self._inflight_post_ids = set()
            self._flushing = False
            self._flush_progress.update({
                "active": False,
                "committed_rows": max(0, committed),
                "failed_rows": max(0, attempted - committed),
                "percent": 100.0,
                "elapsed_seconds": round(
                    time.monotonic()
                    - self._flush_progress_started, 1)
                if self._flush_progress_started else 0.0})
            if committed > 0 or not failures:
                self._flush_count += 1
                self._flushed_rows_total += committed
                self._last_flush_rows = committed
                self._last_flush_at = utcnow()
                self._last_flush_reason = reason
            self._last_flush_error = (
                str(failures[0][2]) if failures else "")
            remaining = self._buffered_count_locked()
        now = time.monotonic()
        if failures:
            # Retry soon, not another full 10-minute interval.
            self._flush_deadline = now + min(
                30.0, max(0.5, self.flush_seconds / 20))
        else:
            self._flush_deadline = now + self.flush_seconds
        self._flush_wake.set()
        if failures:
            raise failures[0][2]
        return self.buffer_stats()

    @staticmethod
    def _failed_keys(exc: BaseException, snap: dict) -> list:
        """Snapshot keys that did not commit. A PartialWriteError
        names them exactly; any other error fails the whole table."""
        failed = getattr(exc, "failed_keys", None)
        if failed is None:
            return list(snap)
        return [key for key in snap if key in failed]

    def _flush_worker(self) -> None:
        """Dedicated async flush thread.

        Flushes every DB_FLUSH_SECONDS (default 600), early when the
        buffer reaches the 100MB byte cap (draining slices until
        back under it), or when an async drain is requested (admin
        Flush now). No row cap and no slice-accumulation trigger: a
        backlog alone never flushes. A failing slice backs off
        briefly instead of spinning against a down Turso, and only
        its failed rows merge back. Writers/fetchers never run or
        wait on this work.
        """
        timer_draining = False
        while not self._flush_stop.is_set():
            wait = max(0.05, min(
                1.0, self._flush_deadline - time.monotonic()))
            self._flush_wake.wait(timeout=wait)
            self._flush_wake.clear()
            if self._flush_stop.is_set():
                return
            while not self._flush_stop.is_set():
                request = self._pop_flush_request()
                with self._buffer_lock:
                    pending = self._buffered_count_locked()
                    over_cap = (self._buffer_bytes
                                >= self.buffer_max_bytes)
                due = time.monotonic() >= self._flush_deadline
                if request is not None:
                    reason, max_rows = request
                    if max_rows is None and pending > self.flush_slice_rows:
                        # Async drain-all, still in small slices so
                        # progress moves and one bad chunk is isolated;
                        # requeue the remainder behind newer requests.
                        max_rows = self.flush_slice_rows
                        with self._flush_requests_lock:
                            self._flush_requests.insert(
                                0, (reason, None))
                    elif max_rows is None:
                        max_rows = None  # final slice incl. checkpoints
                elif over_cap:
                    reason = "cap"
                    max_rows = self.flush_slice_rows
                elif (due or timer_draining) and pending:
                    # Timer drain continues slice by slice until the
                    # buffer is empty, then the next 10-minute
                    # interval starts (flush_buffer set the deadline).
                    timer_draining = True
                    reason, max_rows = "timer", self.flush_slice_rows
                else:
                    timer_draining = False
                    break
                try:
                    self.flush_buffer(reason=reason, max_rows=max_rows)
                except Exception as exc:
                    timer_draining = False
                    print(f"db buffer flush failed (will retry): {exc}")
                    # _flush_locked set a retry deadline; wait for it
                    # (or a fresh wake) instead of hammering Turso.
                    break
                # Loop: next slice immediately while backlog remains.

    def _flush_at_exit(self) -> None:
        try:
            self.flush_buffer(reason="exit")
        except Exception:
            pass

    def close(self) -> None:
        """Stop the flush timer, flush everything, close SQLite."""
        if self._closed:
            return
        self._closed = True
        self._posts_count_stop.set()
        self._flush_stop.set()
        self._flush_wake.set()
        try:
            atexit.unregister(self._flush_at_exit)
        except Exception:
            pass
        error: Exception | None = None
        try:
            self.flush_buffer(reason="shutdown")
        except Exception as exc:
            error = exc
        if self._sqlite is not None:
            with self._lock:
                self._sqlite.close()
                self._sqlite = None
        if error is not None:
            raise error

    def buffer_stats(self) -> dict:
        with self._buffer_lock:
            counts = {
                "buffered_categories": len(self._buf_categories),
                "buffered_topics": len(self._buf_topics),
                "buffered_posts": len(self._buf_posts),
                "buffered_states": len(self._buf_states),
            }
            approx_bytes = self._buffer_bytes
            flushing = self._flushing
            progress = dict(self._flush_progress)
            if progress["active"] and self._flush_progress_started:
                progress["elapsed_seconds"] = round(
                    time.monotonic() - self._flush_progress_started, 1)
        with self._flush_requests_lock:
            queued = len(self._flush_requests)
        seconds_until = None
        next_flush_at = ""
        if self.buffering_enabled:
            seconds_until = max(
                0.0, round(self._flush_deadline - time.monotonic(), 1))
            next_flush_at = (
                datetime.now(timezone.utc)
                + timedelta(seconds=seconds_until)
            ).strftime("%Y-%m-%d %H:%M:%S")
        return {
            "enabled": self.buffering_enabled,
            "flush_seconds": self.flush_seconds,
            **counts,
            "buffered_total": sum(counts.values()),
            "buffer_approx_bytes": approx_bytes,
            "buffer_max_bytes": self.buffer_max_bytes,
            "flush_slice_rows": self.flush_slice_rows,
            "write_batch_rows": self.write_batch_rows,
            "write_pipeline_max_bytes": self.write_pipeline_max_bytes,
            "write_pipeline_max_statements": _PIPELINE_MAX_STATEMENTS,
            "write_pipeline_max_args": _PIPELINE_MAX_ARGS,
            "flushing": flushing,
            "flush_progress": progress,
            "flush_queued_requests": queued,
            "write_concurrency": self.effective_write_concurrency,
            "write_pipeline_timeout_seconds": self.pipeline_timeout,
            "flush_count": self._flush_count,
            "flushed_rows_total": self._flushed_rows_total,
            "last_flush_rows": self._last_flush_rows,
            "last_flush_at": self._last_flush_at,
            "last_flush_reason": self._last_flush_reason,
            "last_flush_error": self._last_flush_error,
            "next_flush_at": next_flush_at,
            "seconds_until_flush": seconds_until,
        }

    def buffered_rows(self, table: str) -> list[dict]:
        with self._buffer_lock:
            return [dict(row) for row in self._buffer_table(table).values()]

    def buffered_states(self) -> dict[str, str]:
        with self._buffer_lock:
            return dict(self._buf_states)

    def _pipeline(self, statements, client_index=None):
        """One Turso pipeline, counted against the concurrency
        budget. client_index targets a specific secondary shard
        (limit errors mark it limited and raise for redistribution
        upstream; never silently reroutes a hashed post batch)."""
        with self._pipeline_semaphore:
            if client_index is not None:
                try:
                    return self._turso_clients[client_index].pipeline(
                        statements)
                except Exception as exc:
                    if self._is_turso_account_error(exc):
                        self._mark_shard_limited(client_index, exc)
                    raise
            return self._pipeline_with_rollover(statements)

    @staticmethod
    def _is_transient(exc: BaseException) -> bool:
        """Timeouts / connection drops / Turso 429+5xx: worth retrying.
        SQL errors and 4xx are not -- retrying cannot fix them."""
        if isinstance(exc, (TimeoutError, ConnectionError, OSError,
                            urllib.error.URLError)):
            return True
        text = str(exc).lower()
        return ("timed out" in text or "timeout" in text
                or "turso http 429" in text
                or any(f"turso http 5{d}" in text for d in "0123456789"))

    def _read_pipeline(self, statements):
        """Idempotent Turso read with transient retry/backoff, so a
        VPN timeout during cursor/topic reads resumes instead of
        crashing the background scrape."""
        delays = getattr(self, "_retry_delays", _PIPELINE_RETRY_DELAYS)
        for attempt in range(len(delays) + 1):
            try:
                return self._pipeline_with_rollover(statements)
            except Exception as exc:
                if attempt >= len(delays) or not self._is_transient(exc):
                    raise
                time.sleep(delays[attempt])

    # -- low level ------------------------------------------------------
    def query(self, sql: str, args: Sequence[Any] = ()) -> list[dict]:
        if self.turso:
            # Reads do not consume the write budget.
            return self._read_pipeline([(sql, list(args))])[0]
        with self._lock:
            cur = self._sqlite.execute(sql, list(args))
            return [dict(row) for row in cur.fetchall()]

    def query_many(self, queries: Sequence[tuple[str, Sequence[Any]]]
                   ) -> list[list[dict]]:
        """Several reads in ONE Turso pipeline (one round-trip)."""
        if self.turso:
            return self._read_pipeline(
                [(sql, list(args)) for sql, args in queries])
        return [self.query(sql, args) for sql, args in queries]

    def execute(self, sql: str, args: Sequence[Any] = (),
                flush_first: bool = True, retry: bool = False) -> None:
        # Direct writes (reset-cursors, schema) flush the buffer first
        # so they can never persist ahead of buffered rows/checkpoints
        # or be overwritten by a later flush. record_run opts out:
        # forcing a full synchronous drain there let two timed-out
        # statements abort a finished scrape.
        if flush_first:
            self.flush_buffer(reason="direct-write")
        if self._parallel_secondaries:
            self._batch_replicated([(sql, list(args))], retry=retry)
            return
        self._batch_direct([(sql, list(args))], retry=retry)

    def batch(self, statements: Sequence[tuple[str, Sequence[Any]]]) -> None:
        self.flush_buffer(reason="direct-write")
        if self._parallel_secondaries:
            self._batch_replicated(statements)
            return
        self._batch_direct(statements)

    def _batch_replicated(self, statements, retry=True,
                          progress=None) -> None:
        """Run statements on every available secondary in
        parallel (schema/state/topics/categories). A limited or
        failing shard is skipped when at least one succeeds; all
        failing raises BatchWriteError. Progress counts once."""
        indices = self._available_shard_indices()
        errors: dict[int, Exception] = {}

        def run(index):
            try:
                self._batch_direct(statements, retry=retry,
                                   client_index=index)
            except Exception as exc:  # noqa: BLE001
                errors[index] = exc

        if len(indices) == 1:
            run(indices[0])
        else:
            with concurrent.futures.ThreadPoolExecutor(
                    max_workers=len(indices),
                    thread_name_prefix="turso-replicate") as pool:
                list(pool.map(run, indices))
        if len(errors) >= len(indices):
            raise BatchWriteError(
                f"replicated write failed on all secondaries: "
                f"{errors[indices[0]]}",
                range(len(statements)))

    @staticmethod
    def _statement_bytes(sql: str, args: Sequence[Any]) -> int:
        return len(sql.encode("utf-8", "ignore")) + sum(
            len(str(arg).encode("utf-8", "ignore")) + 16 for arg in args)

    def _pipeline_chunks(
            self, statements: Sequence[tuple[str, Sequence[Any]]]
    ) -> list[list[tuple[int, tuple[str, list]]]]:
        """Group statements into bounded pipelines, keeping indices.

        A pipeline ends at whichever bound hits first: statement
        count, total bind args (row-work proxy) or estimated bytes.
        A single statement over a bound goes alone (it cannot be
        split further here; _run_pipeline_chunk handles failure)."""
        chunks: list[list[tuple[int, tuple[str, list]]]] = []
        chunk: list[tuple[int, tuple[str, list]]] = []
        chunk_args = 0
        chunk_bytes = 0
        for index, (sql, args) in enumerate(statements):
            args = list(args)
            size = self._statement_bytes(sql, args)
            if chunk and (len(chunk) >= _PIPELINE_MAX_STATEMENTS
                          or chunk_args + len(args)
                          > _PIPELINE_MAX_ARGS
                          or chunk_bytes + size
                          > self.write_pipeline_max_bytes):
                chunks.append(chunk)
                chunk, chunk_args, chunk_bytes = [], 0, 0
            chunk.append((index, (sql, args)))
            chunk_args += len(args)
            chunk_bytes += size
        if chunk:
            chunks.append(chunk)
        return chunks

    def _run_pipeline_chunk(
            self, chunk: list[tuple[int, tuple[str, list]]],
            state: dict, retry: bool = True,
            depth: int = 0,
            client_index=None) -> list[tuple[int, Exception]]:
        """Run one pipeline; on failure split/retry, keep progress.

        Returns [(statement_index, error)] for statements that did
        not commit; [] means the whole chunk committed. A failed
        multi-statement chunk splits in half (bounded depth) so a
        size-related timeout commits as smaller pipelines and a
        single bad statement is isolated from its neighbours; a
        lone statement retries with backoff. Every write routed
        here with retry=True is an idempotent upsert/DDL, so
        re-sending after a read timeout (server may have committed)
        is safe. ``state`` is the per-batch circuit breaker: many
        failures with zero successes = outage, fail fast instead
        of splitting every chunk against a dead Turso."""
        with state["lock"]:
            outage = (state["successes"] == 0 and state["failures"]
                      >= _PIPELINE_OUTAGE_FAILURES)
        if outage:
            error = state["last_error"] or RuntimeError("Turso outage")
            return [(index, error) for index, _ in chunk]
        attempts = len(self._retry_delays) + 1 if retry else 1
        last_error: Exception | None = None
        for attempt in range(attempts):
            try:
                self._pipeline([stmt for _, stmt in chunk],
                               client_index=client_index)
            except Exception as exc:
                last_error = exc
                if self._is_turso_account_error(exc):
                    # Account limited / bad auth pair: splitting
                    # or retrying cannot fix it. Caller marks it
                    # and redistributes / switches account.
                    return [(index, exc) for index, _ in chunk]
                with state["lock"]:
                    state["failures"] += 1
                    state["last_error"] = exc
                    outage = (state["successes"] == 0
                              and state["failures"]
                              >= _PIPELINE_OUTAGE_FAILURES)
                if outage:
                    break
                if retry and len(chunk) > 1 \
                        and depth < _PIPELINE_MAX_SPLIT_DEPTH:
                    mid = len(chunk) // 2
                    return (self._run_pipeline_chunk(
                                chunk[:mid], state, retry, depth + 1,
                                client_index)
                            + self._run_pipeline_chunk(
                                chunk[mid:], state, retry, depth + 1,
                                client_index))
                if attempt < attempts - 1:
                    time.sleep(self._retry_delays[attempt])
                continue
            with state["lock"]:
                state["successes"] += 1
            if state.get("progress") is not None:
                try:
                    state["progress"]([index for index, _ in chunk])
                except Exception:
                    pass  # progress must never fail a write
            return []
        assert last_error is not None
        return [(index, last_error) for index, _ in chunk]

    def _batch_direct(self, statements: Sequence[tuple[str, Sequence[Any]]],
                      retry: bool = True, progress=None,
                      client_index=None) -> None:
        """Batch writes with concurrent, bounded Turso pipelines.

        Chunks (see _pipeline_chunks) run in parallel, bounded by
        the global pipeline semaphore, and ALL chunks are awaited:
        committed chunks stay committed even if a sibling fails.
        Failures raise BatchWriteError naming the exact statement
        indices that did not commit, so callers retry only those
        rows -- never the whole snapshot. SQLite runs one serialised
        transaction instead (all-or-nothing, every index failed)."""
        if not statements:
            return
        if self.turso:
            chunks = self._pipeline_chunks(statements)
            state = {"lock": threading.Lock(), "failures": 0,
                     "successes": 0, "last_error": None,
                     "progress": progress}
            failures: list[tuple[int, Exception]] = []
            if len(chunks) == 1:
                failures = self._run_pipeline_chunk(
                    chunks[0], state, retry=retry,
                    client_index=client_index)
            else:
                workers = min(self.write_concurrency, len(chunks))
                with concurrent.futures.ThreadPoolExecutor(
                        max_workers=workers,
                        thread_name_prefix="turso-write") as pool:
                    futures = [pool.submit(
                        self._run_pipeline_chunk, chunk, state, retry,
                        0, client_index) for chunk in chunks]
                    for future in concurrent.futures.as_completed(
                            futures):
                        failures.extend(future.result())
            if failures:
                failures.sort(key=lambda item: item[0])
                raise BatchWriteError(
                    f"{len(failures)} of {len(statements)} write "
                    f"statements failed: {failures[0][1]}",
                    [index for index, _ in failures])
            return
        with self._lock:
            try:
                self._sqlite.execute("BEGIN")
                for sql, args in statements:
                    self._sqlite.execute(sql, list(args))
                self._sqlite.commit()
                if progress is not None:
                    progress(list(range(len(statements))))
            except Exception as exc:
                self._sqlite.rollback()
                raise BatchWriteError(
                    f"{len(statements)} of {len(statements)} write "
                    f"statements failed: {exc}",
                    range(len(statements))) from exc

    # -- multi-row upserts ------------------------------------------------
    def _upsert_rows(self, table: str, columns: Sequence[str],
                     rows: Sequence[Sequence[Any]], conflict: str,
                     progress=None, conflict_where: str = "",
                     client_index=None) -> int:
        """INSERT many rows per statement, deduped by primary key (id).

        Dedupe matters: SQLite/libSQL rejects a multi-row
        ON CONFLICT DO UPDATE that would touch the same row twice.
        Last occurrence wins, matching sequential upsert order.
        """
        if not rows:
            return 0
        by_id: dict[Any, Sequence[Any]] = {}
        for row in rows:
            by_id[row[0]] = row
        unique = list(by_id.values())
        cols = ",".join(columns)
        one = "(" + ",".join("?" * len(columns)) + ")"
        statements = []
        statement_ids: list[list[Any]] = []
        for i in range(0, len(unique), self.write_batch_rows):
            chunk = unique[i:i + self.write_batch_rows]
            sql = (f"INSERT INTO {table} ({cols}) VALUES "
                   + ",".join(one for _ in chunk)
                   + f" ON CONFLICT(id) DO UPDATE SET {conflict}"
                   + (f" WHERE {conflict_where}"
                      if conflict_where else ""))
            args: list[Any] = []
            for row in chunk:
                args.extend(row)
            statements.append((sql, args))
            statement_ids.append([row[0] for row in chunk])
        def stmt_progress(indices):
            if progress is not None:
                progress(sum(len(statement_ids[i]) for i in indices))
        try:
            self._batch_direct(statements, progress=stmt_progress,
                               client_index=client_index)
        except BatchWriteError as exc:
            # Only the failed statements' rows merge back into the
            # buffer; committed chunks are never re-sent.
            failed = [row_id for index in exc.failed_indices
                      for row_id in statement_ids[index]]
            raise PartialWriteError(str(exc), failed) from exc
        return len(unique)

    def init_schema(self) -> None:
        if self._parallel_secondaries:
            # Schema + FTS on EVERY secondary (existing data shard
            # included); a limited/bad-auth shard is marked and
            # skipped, never primary. One good shard is enough to
            # start: writes redistribute away from the bad one.
            errors = []
            successes = []
            for index in self._available_shard_indices():
                client = self._turso_clients[index]
                try:
                    self._initialise_turso_client(client)
                except Exception as exc:
                    errors.append(exc)
                    if self._is_turso_account_error(exc):
                        self._mark_shard_limited(index, exc)
                    continue
                successes.append(index)
                self._init_fts_shard(index)
            if not successes:
                raise RuntimeError(
                    "Turso init_schema failed on every secondary "
                    f"({len(errors)} tried); check the URL/token "
                    "pairs in SECONDARY_TURSO_ACCOUNTS -- a 404 "
                    "'auth role not found' means a token belongs "
                    f"to a different database: {errors[0]}"
                ) from errors[0]
            if self._turso_active_index not in successes:
                self._turso_active_index = successes[0]
                self.turso = self._turso_clients[successes[0]]
            self._restore_posts_counter_state()
            return
        # Resume on a rolled-over account (DB marker) before
        # touching the primary. A limit/bad-auth error during
        # schema creation marks that account and tries the next
        # one (pipeline layer switches too); only when every
        # account is unusable does this raise, with a clear
        # env-pair message instead of a raw crash loop.
        self._restore_turso_rollover_marker()
        tried: set[int] = set()
        while True:
            index = self._turso_active_index
            tried.add(index)
            try:
                self.batch([(sql, []) for sql in SCHEMA])
                self._migrate()
                break
            except Exception as exc:
                # BatchWriteError wraps the account error text.
                if not self.turso \
                        or not self._is_turso_account_error(exc):
                    raise
                self._mark_shard_limited(index, exc)
                nxt = [i for i in range(len(self._turso_clients))
                       if i not in tried
                       and self._turso_limited_until.get(i, 0)
                       <= time.monotonic()]
                if not nxt or not self._turso_rollover:
                    raise RuntimeError(
                        "Turso init_schema failed: account "
                        f"{index + 1}/{len(self._turso_clients)} "
                        "unusable and no usable account remains; "
                        "check TURSO_DATABASE_URL/TURSO_AUTH_TOKEN "
                        "and SECONDARY_TURSO_ACCOUNTS pairs -- a "
                        "404 'auth role not found' means a token "
                        f"belongs to a different database: {exc}"
                    ) from exc
                self._turso_active_index = nxt[0]
                self.turso = self._turso_clients[nxt[0]]
                self._turso_switch_reason = \
                    self._sanitise_rollover_reason(
                        f"account {index + 1} unusable at "
                        f"init_schema: {exc}")
                self._turso_switched_at = utcnow()
                self._persist_turso_rollover_state()
                print(f"Turso init_schema: account {index + 1} "
                      f"unusable, trying account {nxt[0] + 1}")
        self._init_fts()
        # Restore per-category counter with ONE small state-row
        # read (never COUNT). Quota-blocked primary switches to
        # the rollover account via pipeline layer; if state is
        # unreadable/absent there, seeded baseline stands.
        self._restore_posts_counter_state()

    def _init_fts_shard(self, index: int) -> None:
        """Best-effort FTS5 on one secondary shard."""
        client = self._turso_clients[index]
        try:
            existing = {row.get("name") for row in client.pipeline(
                [("SELECT name FROM sqlite_master WHERE name IN "
                  "('posts_fts', 'topics_fts')", [])])[0]}
            rows = client.pipeline([(
                "SELECT value FROM scrape_state WHERE key=?",
                [_FTS_MARKER_KEY])])[0]
            marker = rows[0].get("value", "") if rows else ""
            for detail_none in (True, False):
                try:
                    for sql in _fts_schema(detail_none):
                        client.pipeline([(sql, [])])
                    break
                except Exception as exc:
                    if "already exists" in str(exc).lower():
                        break
                    raise
            if existing != set(_FTS_TABLES) \
                    or marker != _FTS_MARKER_DONE:
                client.pipeline([
                    ("INSERT INTO posts_fts(posts_fts) "
                     "VALUES('rebuild')", []),
                    ("INSERT INTO topics_fts(topics_fts) "
                     "VALUES('rebuild')", []),
                    ("INSERT INTO scrape_state(key,value,updated_at) "
                     "VALUES(?,?,?) ON CONFLICT(key) DO UPDATE SET "
                     "value=excluded.value, "
                     "updated_at=excluded.updated_at",
                     [_FTS_MARKER_KEY, _FTS_MARKER_DONE, utcnow()]),
                ])
            self._fts_available = True
        except Exception as exc:
            # LIKE fallback per shard in search; never fatal.
            print(f"FTS5 unavailable on secondary {index + 1}, "
                  f"LIKE fallback there: {exc}")

    def _init_fts(self) -> None:
        """Create the FTS5 index + triggers and backfill existing rows.

        Best-effort and idempotent; never raises, because search must
        keep working (via LIKE) even where FTS5 is unavailable:

        - Tables/triggers are CREATE ... IF NOT EXISTS, sent as one
          batch (one Turso pipeline, statements run in order).
        - Backfill is a single atomic 'rebuild' per table, run only
          when the tables were just created or the scrape_state
          marker is not 'done' (first deploy, crash mid-backfill, or
          a previous failure). At ~35k posts that is well under a
          second locally; it is a one-time cost, not per-boot, and
          an interrupted rebuild simply retries next startup.
        - On any failure the triggers are dropped again -- a trigger
          pointing at a broken/missing FTS table would make every
          post write fail -- the marker is cleared so a later
          success rebuilds from scratch, and search uses LIKE.
        """
        try:
            existing = {row.get("name") for row in self.query(
                "SELECT name FROM sqlite_master WHERE name IN "
                "('posts_fts', 'topics_fts')")}
            marker = self.get_state(_FTS_MARKER_KEY, "")
            last_error: Exception | None = None
            for detail_none in (True, False):
                try:
                    self._batch_direct(
                        [(sql, []) for sql in _fts_schema(detail_none)])
                    break
                except Exception as exc:
                    if "already exists" in str(exc).lower():
                        # Concurrent init_schema in another process
                        # won the CREATE race; the objects exist.
                        break
                    last_error = exc
                    self._drop_fts_triggers()
                    # A half-created table from the failed variant
                    # would block the plainer retry (IF NOT EXISTS
                    # would keep the broken definition).
                    self._drop_fts_tables()
            else:
                raise last_error or RuntimeError("FTS5 unavailable")
            if existing != set(_FTS_TABLES) or marker != _FTS_MARKER_DONE:
                self._batch_direct([
                    ("INSERT INTO posts_fts(posts_fts) VALUES('rebuild')",
                     []),
                    ("INSERT INTO topics_fts(topics_fts) "
                     "VALUES('rebuild')", []),
                ])
                self.set_state(_FTS_MARKER_KEY, _FTS_MARKER_DONE,
                               immediate=True)
            self._fts_available = True
            self._fts_error = ""
        except Exception as exc:
            self._fts_available = False
            self._fts_error = str(exc)
            print(f"FTS5 search index unavailable, using LIKE "
                  f"fallback: {exc}")
            self._drop_fts_triggers()
            try:
                # Rows written while triggers are dropped are not
                # indexed; force a rebuild if FTS later succeeds.
                self.set_state(_FTS_MARKER_KEY, "", immediate=True)
            except Exception:
                pass

    def _drop_fts_triggers(self) -> None:
        try:
            self._batch_direct([
                (f"DROP TRIGGER IF EXISTS {name}", [])
                for name in _FTS_TRIGGERS])
        except Exception:
            pass

    def _drop_fts_tables(self) -> None:
        try:
            self._batch_direct([
                (f"DROP TABLE IF EXISTS {name}", [])
                for name in _FTS_TABLES])
        except Exception:
            pass

    def _migrate(self) -> None:
        """Additive migrations for databases created before a column
        existed (live Turso DB included). Idempotent: checks first,
        and a duplicate-column race is ignored."""
        try:
            cols = {row.get("name") for row in
                    self.query("PRAGMA table_info(posts)")}
        except Exception:
            cols = set()
        if "body_bbcode" not in cols:
            try:
                self.execute(
                    "ALTER TABLE posts ADD COLUMN body_bbcode TEXT DEFAULT ''")
            except Exception as exc:
                if "duplicate" not in str(exc).lower():
                    raise

    # -- upserts: buffered (default) or immediate -----------------------
    # Public upsert_* buffer in memory and flush every
    # DB_FLUSH_SECONDS; _write_* are the direct multi-row SQL writes
    # the flush itself (and write-through mode) uses.
    def upsert_categories(self, categories: Iterable[dict]) -> int:
        return self._buffer_add("categories", categories)

    def upsert_topics(self, topics: Iterable[dict]) -> int:
        return self._buffer_add("topics", topics)

    def upsert_posts(self, posts: Iterable[dict]) -> int:
        return self._buffer_add("posts", posts)

    def _upsert_replicated(self, table, columns, rows, conflict,
                           progress=None, conflict_where="") -> int:
        """Upsert rows to EVERY available secondary in parallel
        (topics/categories: small, and every shard needs them for
        joins/search). Limited/failing shard skipped if one
        succeeds; progress counted once."""
        if not self._parallel_secondaries:
            return self._upsert_rows(
                table, columns, rows, conflict, progress=progress,
                conflict_where=conflict_where)
        if not rows:
            return 0
        indices = self._available_shard_indices()
        errors: dict[int, Exception] = {}
        counts: dict[int, int] = {}

        def run(index):
            try:
                counts[index] = self._upsert_rows(
                    table, columns, rows, conflict,
                    conflict_where=conflict_where,
                    client_index=index)
            except Exception as exc:  # noqa: BLE001
                errors[index] = exc

        with concurrent.futures.ThreadPoolExecutor(
                max_workers=len(indices),
                thread_name_prefix="turso-replicate") as pool:
            list(pool.map(run, indices))
        if not counts:
            exc = errors[indices[0]]
            if isinstance(exc, PartialWriteError):
                raise exc
            raise PartialWriteError(
                str(exc), [row[0] for row in rows]) from exc
        count = max(counts.values())
        if progress is not None:
            progress(count)
        return count

    def _write_posts_sharded(self, rows, conflict, progress=None,
                             conflict_where="") -> int:
        """Split a flush slice across secondaries simultaneously,
        hashed by post id. A limited shard's rows redistribute to
        the next available secondary (loop, max one pass per
        account); non-limit failures collect as failed keys."""
        columns = ["id", "topic_id", "category_id", "author",
                   "body_text", "body_bbcode", "created_at",
                   "edited_at", "position", "scraped_at"]
        pending = list(rows)
        committed = 0
        failed_keys: set = set()
        last_error = None
        for _pass in range(len(self._turso_clients) + 1):
            if not pending:
                break
            available = self._available_shard_indices()
            groups: dict[int, list] = {}
            for row in pending:
                index = self._shard_index_for_post(row[0], available)
                groups.setdefault(index, []).append(row)
            results: dict[int, int] = {}
            errors: dict[int, Exception] = {}

            def run(index, group):
                try:
                    results[index] = self._upsert_rows(
                        "posts", columns, group, conflict,
                        progress=progress,
                        conflict_where=conflict_where,
                        client_index=index)
                except Exception as exc:  # noqa: BLE001
                    errors[index] = exc

            with concurrent.futures.ThreadPoolExecutor(
                    max_workers=len(groups),
                    thread_name_prefix="turso-shard-write") as pool:
                futures = [pool.submit(run, index, group)
                           for index, group in groups.items()]
                for future in futures:
                    future.result()
            committed += sum(results.values())
            pending = []
            for index, exc in errors.items():
                last_error = exc
                group = groups[index]
                if self._is_turso_account_error(exc):
                    # Redistribute this shard's uncommitted rows.
                    if isinstance(exc, PartialWriteError):
                        keys = set(exc.failed_keys)
                        pending.extend(
                            row for row in group if row[0] in keys)
                        committed += len(group) - len(keys)
                    else:
                        pending.extend(group)
                elif isinstance(exc, PartialWriteError):
                    failed_keys |= set(exc.failed_keys)
                    committed += len(group) - len(exc.failed_keys)
                else:
                    failed_keys |= {row[0] for row in group}
            if pending and len(self._available_shard_indices(
                    exclude=tuple(errors))) == 0:
                break
            if pending and all(
                    self._turso_limited_until.get(i, 0)
                    > time.monotonic()
                    for i in range(len(self._turso_clients))):
                break  # every secondary limited; rows stay buffered
        if pending:
            failed_keys |= {row[0] for row in pending}
        if failed_keys:
            raise PartialWriteError(
                str(last_error or "sharded post write failed"),
                failed_keys)
        return committed

    def _write_categories(self, categories: Iterable[dict], progress=None) -> int:
        now = utcnow()
        rows = [
            [c["id"], c.get("name", ""), c.get("description", ""),
             c.get("group_name", ""), c.get("topic_count", 0),
             c.get("post_count", 0), c.get("last_post_at", ""),
             c.get("last_post_by", ""), now]
            for c in categories
        ]
        return self._upsert_replicated(
            "categories",
            ["id", "name", "description", "group_name", "topic_count",
             "post_count", "last_post_at", "last_post_by", "updated_at"],
            rows,
            """name=excluded.name, description=excluded.description,
               group_name=excluded.group_name,
               topic_count=excluded.topic_count,
               post_count=excluded.post_count,
               last_post_at=excluded.last_post_at,
               last_post_by=excluded.last_post_by,
               updated_at=excluded.updated_at""", progress=progress)

    def _write_topics(self, topics: Iterable[dict], progress=None) -> int:
        now = utcnow()
        rows = [
            [t["id"], t.get("category_id", 0), t.get("title", ""),
             t.get("author", ""), t.get("replies", 0), t.get("views", 0),
             int(bool(t.get("sticky"))), int(bool(t.get("closed"))),
             t.get("last_post_at", ""), t.get("last_post_by", ""), now]
            for t in topics
        ]
        return self._upsert_replicated(
            "topics",
            ["id", "category_id", "title", "author", "replies", "views",
             "sticky", "closed", "last_post_at", "last_post_by",
             "scraped_at"],
            rows,
            """category_id=CASE WHEN excluded.category_id>0
                 THEN excluded.category_id ELSE topics.category_id END,
               title=CASE WHEN excluded.title<>''
                 THEN excluded.title ELSE topics.title END,
               author=CASE WHEN excluded.author<>''
                 THEN excluded.author ELSE topics.author END,
               replies=excluded.replies, views=excluded.views,
               sticky=excluded.sticky, closed=excluded.closed,
               last_post_at=excluded.last_post_at,
               last_post_by=excluded.last_post_by,
               scraped_at=excluded.scraped_at""", progress=progress)

    def _write_posts(self, posts: Iterable[dict], progress=None) -> int:
        now = utcnow()
        rows = [
            [p["id"], p.get("topic_id", 0), p.get("category_id", 0),
             p.get("author", ""), p.get("body_text", ""),
             p.get("body_bbcode", ""),
             p.get("created_at", ""), p.get("edited_at", ""),
             p.get("position", 0), now]
            for p in posts
        ]
        if self._parallel_secondaries:
            return self._write_posts_sharded(
                rows,
                """topic_id=excluded.topic_id,
               category_id=CASE WHEN excluded.category_id>0
                 THEN excluded.category_id ELSE posts.category_id END,
               author=CASE WHEN excluded.author<>''
                 THEN excluded.author ELSE posts.author END,
               body_text=CASE WHEN excluded.body_text<>''
                 THEN excluded.body_text ELSE posts.body_text END,
               body_bbcode=CASE WHEN excluded.body_bbcode<>''
                 THEN excluded.body_bbcode ELSE posts.body_bbcode END,
               created_at=CASE WHEN excluded.created_at<>''
                 THEN excluded.created_at ELSE posts.created_at END,
               edited_at=excluded.edited_at, position=excluded.position,
               scraped_at=excluded.scraped_at""", progress=progress,
                conflict_where="""posts.body_bbcode='' OR posts.body_text=''
               OR posts.author='' OR posts.created_at=''
               OR excluded.body_text<>posts.body_text
               OR excluded.body_bbcode<>posts.body_bbcode
               OR excluded.edited_at<>posts.edited_at""")
        return self._upsert_rows(
            "posts",
            ["id", "topic_id", "category_id", "author", "body_text",
             "body_bbcode", "created_at", "edited_at", "position",
             "scraped_at"],
            rows,
            """topic_id=excluded.topic_id,
               category_id=CASE WHEN excluded.category_id>0
                 THEN excluded.category_id ELSE posts.category_id END,
               author=CASE WHEN excluded.author<>''
                 THEN excluded.author ELSE posts.author END,
               body_text=CASE WHEN excluded.body_text<>''
                 THEN excluded.body_text ELSE posts.body_text END,
               body_bbcode=CASE WHEN excluded.body_bbcode<>''
                 THEN excluded.body_bbcode ELSE posts.body_bbcode END,
               created_at=CASE WHEN excluded.created_at<>''
                 THEN excluded.created_at ELSE posts.created_at END,
               edited_at=excluded.edited_at, position=excluded.position,
               scraped_at=excluded.scraped_at""", progress=progress,
            # Re-scraped duplicates are a cheap no-op on Turso
            # instead of a full row+index rewrite; only fill missing
            # fields (e.g. BBCode backfill) or apply real edits.
            conflict_where="""posts.body_bbcode='' OR posts.body_text=''
               OR posts.author='' OR posts.created_at=''
               OR excluded.body_text<>posts.body_text
               OR excluded.body_bbcode<>posts.body_bbcode
               OR excluded.edited_at<>posts.edited_at""")

    # -- scrape state (resumable cursors) -------------------------------
    def get_state(self, key: str, default: str = "") -> str:
        # Buffered checkpoints overlay the DB: a cursor set seconds ago
        # reads back correctly before the next flush persists it.
        with self._buffer_lock:
            if key in self._buf_states:
                return self._buf_states[key]
        if self._parallel_secondaries:
            values = [row["value"] for _i, rows in
                      self._query_all_shards(
                          "SELECT value FROM scrape_state "
                          "WHERE key=?", [key])
                      for row in rows if row.get("value")]
            if not values:
                return default
            if "done" in values:
                return "done"
            return max(values, key=lambda v: (
                int(v) if str(v).isdigit() else -1, str(v)))
        rows = self.query("SELECT value FROM scrape_state WHERE key=?", [key])
        return rows[0]["value"] if rows else default

    def set_state(self, key: str, value: str,
                  immediate: bool = False) -> None:
        if immediate:
            # Settings that must survive an immediate restart (admin
            # req/s) write through; drop any buffered copy first so a
            # later flush cannot overwrite the newer value.
            with self._buffer_lock:
                self._buffer_bytes -= self._buf_sizes["states"].pop(key, 0)
                self._buf_states.pop(key, None)
                self._buf_state_seqs.pop(key, None)
            self._write_states({key: value})
            return
        self._buffer_add_states({key: value})

    def get_states(self, keys: Sequence[str]) -> dict[str, str]:
        """Bulk cursor read: one query instead of one per topic/category."""
        out: dict[str, str] = {}
        keys = list(dict.fromkeys(keys))
        for i in range(0, len(keys), 200):
            chunk = keys[i:i + 200]
            marks = ",".join("?" * len(chunk))
            sql = (f"SELECT key, value FROM scrape_state "
                   f"WHERE key IN ({marks})")
            if self._parallel_secondaries:
                # scrape_state replicates to every secondary:
                # one shard answers (stale copy only re-scrapes
                # duplicates, never loses posts). Querying all
                # shards made enumeration wait on the slowest.
                shard_rows = None
                last_exc = None
                for idx in self._available_shard_indices():
                    try:
                        shard_rows = self._query_shard(
                            idx, sql, chunk, timeout=5.0)
                        break
                    except Exception as exc:  # noqa: BLE001
                        last_exc = exc
                if shard_rows is None:
                    raise last_exc or RuntimeError("no shard")
            else:
                shard_rows = self.query(sql, chunk)
            for row in shard_rows:
                old = out.get(row["key"])
                value = row["value"]
                if old is None or value == "done" or (
                        str(value).isdigit()
                        and (not str(old).isdigit()
                             or int(value) > int(old))):
                    out[row["key"]] = value
        with self._buffer_lock:
            for key in keys:
                if key in self._buf_states:
                    out[key] = self._buf_states[key]
        return out

    def set_states(self, states: dict[str, str]) -> None:
        """Buffer checkpoints; they flush with the rows they cover."""
        self._buffer_add_states(states)

    def _write_states(self, states: dict[str, str], progress=None) -> None:
        """Bulk cursor write. In parallel-secondary mode state
        (checkpoints + counter) replicates to every available
        secondary; a limited shard is skipped if one succeeds."""
        if not states:
            return
        now = utcnow()
        keys = list(states)
        statements = [
                ("""INSERT INTO scrape_state(key,value,updated_at) VALUES(?,?,?)
                    ON CONFLICT(key) DO UPDATE SET value=excluded.value,
                    updated_at=excluded.updated_at""",
                 [key, states[key], now])
                for key in keys]
        try:
            if self._parallel_secondaries:
                self._batch_replicated(statements)
            else:
                self._batch_direct(statements)
            if progress is not None:
                progress(len(keys))
        except BatchWriteError as exc:
            raise PartialWriteError(
                str(exc),
                [keys[index] for index in exc.failed_indices]) from exc

    def topics_with_posts(self, topic_ids: Sequence[int]) -> set[int]:
        """Which of these topics already have indexed posts (one query)."""
        out: set[int] = set()
        ids = list(dict.fromkeys(int(t) for t in topic_ids))
        for i in range(0, len(ids), 200):
            chunk = ids[i:i + 200]
            marks = ",".join("?" * len(chunk))
            for row in self._query_merged(
                    f"SELECT DISTINCT topic_id FROM posts "
                    f"WHERE topic_id IN ({marks})", chunk,
                    key="topic_id"):
                out.add(int(row["topic_id"]))
        # Buffered posts count too, or latest mode would re-fetch the
        # first page of every topic scraped in the last minute.
        wanted = set(ids)
        with self._buffer_lock:
            for post in self._buf_posts.values():
                topic_id = int(post.get("topic_id") or 0)
                if topic_id in wanted:
                    out.add(topic_id)
        return out

    def topic_post_counts(self, topic_ids: Sequence[int]) -> dict[int, int]:
        """Indexed post count per topic (DB + buffer, bulk queries).

        Backfill uses this to skip topics already fully indexed when
        cursors were lost (restart before checkpoints persisted):
        re-scraping them only re-upserts duplicates and the posts
        count looks frozen for as long as the redo takes."""
        out: dict[int, int] = {}
        ids = list(dict.fromkeys(int(t) for t in topic_ids))
        if self._parallel_secondaries:
            # Distinct post ids merged across shards (a redistributed
            # duplicate must not inflate the fully-indexed skip).
            seen: dict[int, set] = {}
            for i in range(0, len(ids), 200):
                chunk = ids[i:i + 200]
                marks = ",".join("?" * len(chunk))
                for _idx, rows in self._query_all_shards(
                        f"SELECT topic_id, id FROM posts "
                        f"WHERE topic_id IN ({marks})", chunk):
                    for row in rows:
                        seen.setdefault(
                            int(row["topic_id"]), set()).add(
                                int(row["id"]))
            out = {tid: len(pids) for tid, pids in seen.items()}
        else:
            for i in range(0, len(ids), 200):
                chunk = ids[i:i + 200]
                marks = ",".join("?" * len(chunk))
                for row in self.query(
                        f"SELECT topic_id, COUNT(*) AS n FROM posts "
                        f"WHERE topic_id IN ({marks}) GROUP BY topic_id",
                        chunk):
                    out[int(row["topic_id"])] = int(row["n"])
        wanted = set(ids)
        with self._buffer_lock:
            # Buffered posts may duplicate DB rows; count distinct
            # buffered IDs per topic as an upper bound only when the
            # topic has no DB rows yet (exactness matters for the
            # fully-indexed skip, which must never skip missing
            # posts -- overcounting buffered duplicates could).
            per_topic: dict[int, set] = {}
            for post_id, post in self._buf_posts.items():
                topic_id = int(post.get("topic_id") or 0)
                if topic_id in wanted and topic_id not in out:
                    per_topic.setdefault(topic_id, set()).add(post_id)
            for topic_id, post_ids in per_topic.items():
                out[topic_id] = len(post_ids)
        return out

    def topic_full_pages(self, topic_ids: Sequence[int],
                         per_page: int = 20) -> dict[int, set[int]]:
        """Pages (1-based) already fully indexed per topic.

        Huge topics are only ever partially indexed when a restart
        loses the write buffer + cursors; without this, backfill
        re-fetches every page from page 1 and flushed rows are all
        duplicates until it passes the old frontier -- the posts
        count looks frozen for many minutes. A page with a full
        per_page posts in the DB needs no re-fetch (new posts
        append to later pages; edits caught by reindex)."""
        out: dict[int, set[int]] = {}
        ids = list(dict.fromkeys(int(t) for t in topic_ids))
        per_page = max(1, int(per_page))
        if self._parallel_secondaries:
            seen: dict[tuple[int, int], set] = {}
            for i in range(0, len(ids), 200):
                chunk = ids[i:i + 200]
                marks = ",".join("?" * len(chunk))
                for _idx, rows in self._query_all_shards(
                        f"SELECT topic_id, id, position FROM posts "
                        f"WHERE topic_id IN ({marks}) "
                        f"AND position > 0", chunk):
                    for row in rows:
                        page = (int(row["position"]) - 1) // per_page
                        seen.setdefault(
                            (int(row["topic_id"]), page),
                            set()).add(int(row["id"]))
            for (tid, page), pids in seen.items():
                if len(pids) >= per_page:
                    out.setdefault(tid, set()).add(page + 1)
            return out
        for i in range(0, len(ids), 200):
            chunk = ids[i:i + 200]
            marks = ",".join("?" * len(chunk))
            for row in self.query(
                    f"SELECT topic_id, (position - 1) / {per_page} "
                    f"AS pg, COUNT(*) AS n FROM posts "
                    f"WHERE topic_id IN ({marks}) AND position > 0 "
                    f"GROUP BY topic_id, pg", chunk):
                if int(row["n"]) >= per_page:
                    out.setdefault(int(row["topic_id"]), set()).add(
                        int(row["pg"]) + 1)
        return out

    def topic_index_state(self, topic_ids: Sequence[int],
                          per_page: int = 20):
        """(post_counts, full_pages) in ONE query per shard.

        Backfill enumeration used to run topic_post_counts() AND
        topic_full_pages() per category list page -- two Turso
        round-trips (parallel mode: both fetched every post id of
        25 topics) on top of the cursor read, so already-indexed
        regions enumerated at ~0.3 list pages/s and the posts
        count looked stuck. One merged query halves that."""
        ids = list(dict.fromkeys(int(t) for t in topic_ids))
        per_page = max(1, int(per_page))
        counts: dict[int, int] = {}
        full: dict[int, set[int]] = {}
        if not ids:
            return counts, full
        if self._parallel_secondaries:
            # Aggregate in SQL per shard: fetching every post id
            # of 400 window topics from every shard was the
            # enumeration bottleneck. COUNT(DISTINCT id) per
            # shard/page; a redistributed duplicate on two shards
            # can only inflate a count after a limit event, and
            # the skip it enables is rechecked by reindex.
            for i in range(0, len(ids), 200):
                chunk = ids[i:i + 200]
                marks = ",".join("?" * len(chunk))
                for _idx, rows in self._query_all_shards(
                        f"SELECT topic_id, CASE WHEN position > 0 "
                        f"THEN (position - 1) / {per_page} ELSE -1 END "
                        f"AS pg, COUNT(DISTINCT id) AS n FROM posts "
                        f"WHERE topic_id IN ({marks}) "
                        f"GROUP BY topic_id, pg", chunk, timeout=5.0):
                    for row in rows:
                        tid = int(row["topic_id"])
                        counts[tid] = counts.get(tid, 0) + int(row["n"])
                        if int(row["pg"]) >= 0 and \
                                int(row["n"]) >= per_page:
                            full.setdefault(tid, set()).add(
                                int(row["pg"]) + 1)
        else:
            for i in range(0, len(ids), 200):
                chunk = ids[i:i + 200]
                marks = ",".join("?" * len(chunk))
                for row in self.query(
                        f"SELECT topic_id, CASE WHEN position > 0 "
                        f"THEN (position - 1) / {per_page} ELSE -1 END "
                        f"AS pg, COUNT(*) AS n FROM posts "
                        f"WHERE topic_id IN ({marks}) "
                        f"GROUP BY topic_id, pg", chunk):
                    tid = int(row["topic_id"])
                    counts[tid] = counts.get(tid, 0) + int(row["n"])
                    if int(row["pg"]) >= 0 and \
                            int(row["n"]) >= per_page:
                        full.setdefault(tid, set()).add(
                            int(row["pg"]) + 1)
        wanted = set(ids)
        with self._buffer_lock:
            per_topic: dict[int, set] = {}
            for post_id, post in self._buf_posts.items():
                topic_id = int(post.get("topic_id") or 0)
                if topic_id in wanted and topic_id not in counts:
                    per_topic.setdefault(topic_id, set()).add(post_id)
            for topic_id, post_ids in per_topic.items():
                counts[topic_id] = len(post_ids)
        return counts, full

    def record_run(self, mode: str, started: str, pages: int, topics: int,
                   posts: int, errors: int, note: str = "") -> None:
        # History only: never flush-first, retry transient timeouts
        # (a duplicate history row after an ambiguous timeout is
        # harmless; aborting the scrape is not).
        self.execute(
            """INSERT INTO scrape_runs(started_at,finished_at,mode,pages,topics,posts,errors,note)
               VALUES(?,?,?,?,?,?,?,?)""",
            [started, utcnow(), mode, pages, topics, posts, errors, note[:500]],
            flush_first=False, retry=True,
        )

    # -- reads for the website ------------------------------------------
    _POST_COLS = """p.id, p.topic_id, p.category_id, p.author, p.body_text,
                    p.body_bbcode,
                    p.created_at, p.position, t.title AS topic_title,
                    c.name AS category_name"""

    # Reads merge buffered (not yet flushed) rows over DB rows, so the
    # UI sees scraped data immediately; only durability lags a flush.
    @staticmethod
    def _overlay(db_row: dict | None, buffered: dict) -> dict:
        merged = dict(db_row or {})
        for field, value in buffered.items():
            if value in ("", None, 0) and merged.get(field) not in ("", None, 0):
                continue
            merged[field] = value
        return merged

    def _enrich_post(self, post: dict) -> dict:
        post = dict(post)
        if not post.get("topic_title") and post.get("topic_id"):
            with self._buffer_lock:
                topic = self._buf_topics.get(post["topic_id"])
            if topic:
                post["topic_title"] = topic.get("title", "")
            else:
                rows = self.query(
                    "SELECT title FROM topics WHERE id=?",
                    [post["topic_id"]])
                post["topic_title"] = rows[0]["title"] if rows else ""
        if not post.get("category_name") and post.get("category_id"):
            with self._buffer_lock:
                category = self._buf_categories.get(post["category_id"])
            if category:
                post["category_name"] = category.get("name", "")
            else:
                rows = self.query(
                    "SELECT name FROM categories WHERE id=?",
                    [post["category_id"]])
                post["category_name"] = rows[0]["name"] if rows else ""
        return post

    def _merge_posts(self, db_posts, buffered_posts) -> list[dict]:
        by_id = {int(p["id"]): p for p in db_posts}
        for post in buffered_posts:
            by_id[int(post["id"])] = self._enrich_post(
                self._overlay(by_id.get(int(post["id"])), post))
        return list(by_id.values())

    def _merge_topics(self, db_topics, buffered_topics) -> list[dict]:
        by_id = {int(t["id"]): t for t in db_topics}
        for topic in buffered_topics:
            merged = self._overlay(by_id.get(int(topic["id"])), topic)
            if not merged.get("category_name") and merged.get("category_id"):
                with self._buffer_lock:
                    category = self._buf_categories.get(
                        merged["category_id"])
                merged["category_name"] = (
                    category.get("name", "") if category else "")
            by_id[int(topic["id"])] = merged
        return list(by_id.values())

    @staticmethod
    def _post_sort_key(post: dict):
        return (post.get("created_at") or "", int(post["id"]))

    def latest_posts(self, limit: int = 50, offset: int = 0) -> list[dict]:
        buffered = self.buffered_rows("posts")
        fetch = limit + offset + len(buffered)
        rows = self._query_merged(
            f"""SELECT {self._POST_COLS} FROM posts p
                LEFT JOIN topics t ON t.id=p.topic_id
                LEFT JOIN categories c ON c.id=p.category_id
                ORDER BY p.created_at DESC, p.id DESC LIMIT ?""",
            [fetch],
        )
        merged = self._merge_posts(rows, buffered)
        merged.sort(key=self._post_sort_key, reverse=True)
        return merged[offset:offset + limit]

    def latest_posts_page(self, limit: int = 5_000,
                          offset: int = 0) -> list[dict]:
        """One newest-first page straight from the DB (LIMIT/OFFSET).

        Used to fill the byte-budget cache on refresh: pages are pulled
        until the budget fills, however many posts that takes — there
        is no post-count cap. Caller flushes the write buffer first so
        buffered rows are included via the DB.
        """
        if self._parallel_secondaries:
            rows = self._query_merged(
                f"""SELECT {self._POST_COLS} FROM posts p
                    LEFT JOIN topics t ON t.id=p.topic_id
                    LEFT JOIN categories c ON c.id=p.category_id
                    ORDER BY p.created_at DESC, p.id DESC
                    LIMIT ?""",
                [int(limit) + int(offset)])
            rows.sort(key=self._post_sort_key, reverse=True)
            return rows[int(offset):int(offset) + int(limit)]
        return self.query(
            f"""SELECT {self._POST_COLS} FROM posts p
                LEFT JOIN topics t ON t.id=p.topic_id
                LEFT JOIN categories c ON c.id=p.category_id
                ORDER BY p.created_at DESC, p.id DESC LIMIT ? OFFSET ?""",
            [int(limit), int(offset)],
        )

    # -- search ---------------------------------------------------------
    # Semantics are defined once in forum_index/searching.py: token
    # queries match every token as a word prefix across body_text,
    # body_bbcode, author and topic title; other queries are literal
    # substrings. Token queries use the FTS5 index when available and
    # fall back to per-token LIKE (a superset: also mid-word) when it
    # is not, so search never breaks. Results always merge the write
    # buffer over the DB, newest first, and pagination slices the
    # merged list -- fetching the top (limit+offset) from each source
    # is sufficient, because any post in the merged top N ranks in
    # the top N of its own source.
    @staticmethod
    def _fts_missing(exc: Exception) -> bool:
        msg = str(exc).lower()
        return any(s in msg for s in (
            "no such table: posts_fts", "no such table: topics_fts",
            "no such module", "fts5", "unable to use function match"))

    def _search_posts_db(self, q, author, category_id, fetch):
        """Top `fetch` matching DB rows, newest first (no buffer).
        Parallel secondaries: search every shard (incl. the
        pre-sharding data account), merge + dedupe by post id."""
        if self._parallel_secondaries:
            rows, errors = [], []
            indices = self._available_shard_indices()

            def run(index):
                try:
                    return self._search_posts_db_on(
                        lambda sql, args=(): self._query_shard(
                            index, sql, args),
                        q, author, category_id, fetch,
                        fts_ok=True)
                except Exception as exc:  # noqa: BLE001
                    errors.append(exc)
                    return []

            with concurrent.futures.ThreadPoolExecutor(
                    max_workers=len(indices),
                    thread_name_prefix="turso-search") as pool:
                for shard_rows in pool.map(run, indices):
                    rows.extend(shard_rows)
            if not rows and len(errors) >= len(indices) and errors:
                raise errors[0]
            merged = self._dedupe_rows(rows)
            merged.sort(key=self._post_sort_key, reverse=True)
            return merged[:fetch]
        return self._search_posts_db_on(
            self.query, q, author, category_id, fetch,
            fts_ok=self._fts_available is not False)

    def _search_posts_db_on(self, query, q, author, category_id,
                            fetch, fts_ok=True):
        filters, filter_args = [], []
        if author:
            filters.append("p.author = ?")
            filter_args.append(author)
        if category_id:
            filters.append("p.category_id = ?")
            filter_args.append(category_id)
        if q and is_token_query(q) and fts_ok:
            # Per token: the token may match the post itself or its
            # topic title/author, so multi-token queries can span
            # fields ("platformer coyote": title + body).
            where, args = [], []
            for token in query_tokens(q):
                expr = fts_match_expr([token])
                where.append(
                    "(p.id IN (SELECT rowid FROM posts_fts "
                    "WHERE posts_fts MATCH ?) "
                    "OR p.topic_id IN (SELECT rowid FROM topics_fts "
                    "WHERE topics_fts MATCH ?))")
                args += [expr, expr]
            try:
                # Narrow inner query first (ids only, sorted, limited)
                # so a common term matching most of the table does
                # not materialise body_text/body_bbcode for every
                # match before LIMIT; wide columns join only for the
                # page. ~2x faster on common terms in local bench.
                return query(
                    f"""SELECT {self._POST_COLS} FROM (
                            SELECT p.id AS pid FROM posts p
                            WHERE {' AND '.join(where + filters)}
                            ORDER BY p.created_at DESC, p.id DESC
                            LIMIT ?) s
                        JOIN posts p ON p.id=s.pid
                        LEFT JOIN topics t ON t.id=p.topic_id
                        LEFT JOIN categories c ON c.id=p.category_id
                        ORDER BY p.created_at DESC, p.id DESC""",
                    args + filter_args + [fetch])
            except Exception as exc:
                if self._fts_missing(exc) \
                        and not self._parallel_secondaries:
                    self._fts_available = False
                    self._fts_error = str(exc)
                if self._is_turso_account_error(exc):
                    raise
                print(f"FTS search failed, LIKE fallback: {exc}")
                # fall through to LIKE below
        where, args = [], []
        if q:
            if is_token_query(q):
                for token in query_tokens(q):
                    like = like_pattern(token)
                    where.append(
                        "(p.body_text LIKE ? ESCAPE '\\' "
                        "OR p.body_bbcode LIKE ? ESCAPE '\\' "
                        "OR p.author LIKE ? ESCAPE '\\' "
                        "OR t.title LIKE ? ESCAPE '\\')")
                    args += [like, like, like, like]
            else:
                like = like_pattern(q)
                where.append(
                    "(p.body_text LIKE ? ESCAPE '\\' "
                    "OR p.body_bbcode LIKE ? ESCAPE '\\' "
                    "OR p.author LIKE ? ESCAPE '\\' "
                    "OR t.title LIKE ? ESCAPE '\\')")
                args += [like, like, like, like]
        clause = ("WHERE " + " AND ".join(where + filters)) \
            if (where or filters) else ""
        return query(
            f"""SELECT {self._POST_COLS} FROM posts p
                LEFT JOIN topics t ON t.id=p.topic_id
                LEFT JOIN categories c ON c.id=p.category_id
                {clause}
                ORDER BY p.created_at DESC, p.id DESC LIMIT ?""",
            args + filter_args + [fetch])

    def search_posts(self, q: str = "", author: str = "",
                     category_id: int = 0, limit: int = 50,
                     offset: int = 0) -> list[dict]:
        q = (q or "").strip()
        need = limit + offset
        rows = self._search_posts_db(q, author, category_id, need)
        # Buffered (not yet flushed) matches, newest first. If the DB
        # already filled the page, buffered posts at/older than its
        # oldest row cannot enter the merged top `need` (there are
        # already `need` newer unique DB posts), so stop scanning
        # there instead of walking the whole buffer.
        cutoff = self._post_sort_key(rows[-1]) if len(rows) >= need \
            and need > 0 else None
        with self._buffer_lock:
            titles = {tid: (t.get("title") or "")
                      for tid, t in self._buf_topics.items()}
        buffered = []
        candidates = sorted(self.buffered_rows("posts"),
                            key=self._post_sort_key, reverse=True)
        for post in candidates:
            if cutoff is not None \
                    and self._post_sort_key(post) <= cutoff:
                break
            if author and post.get("author") != author:
                continue
            if category_id and int(post.get("category_id") or 0) \
                    != category_id:
                continue
            if q and not matches_query(
                    q, post.get("body_text"), post.get("body_bbcode"),
                    post.get("author"),
                    titles.get(post.get("topic_id"), "")):
                continue
            buffered.append(post)
            if len(buffered) >= need:
                break
        merged = self._merge_posts(rows, buffered)
        merged.sort(key=self._post_sort_key, reverse=True)
        return merged[offset:offset + limit]

    def search_topics(self, q: str = "", limit: int = 50,
                      offset: int = 0) -> list[dict]:
        q = (q or "").strip()
        need = limit + offset
        rows = None
        if q and is_token_query(q) and self._fts_available is not False:
            try:
                rows = self._query_merged(
                    """SELECT t.*, c.name AS category_name FROM (
                           SELECT t.id AS tid FROM topics t
                           WHERE t.id IN (SELECT rowid FROM topics_fts
                                          WHERE topics_fts MATCH ?)
                           ORDER BY t.last_post_at DESC, t.id DESC
                           LIMIT ?) s
                       JOIN topics t ON t.id=s.tid
                       LEFT JOIN categories c ON c.id=t.category_id
                       ORDER BY t.last_post_at DESC, t.id DESC""",
                    [fts_match_expr(query_tokens(q)), need])
            except Exception as exc:
                if self._fts_missing(exc):
                    self._fts_available = False
                    self._fts_error = str(exc)
                print(f"FTS topic search failed, LIKE fallback: {exc}")
                rows = None
        if rows is None:
            if not q:
                rows = self._query_merged(
                    """SELECT t.*, c.name AS category_name FROM topics t
                       LEFT JOIN categories c ON c.id=t.category_id
                       ORDER BY t.last_post_at DESC, t.id DESC LIMIT ?""",
                    [need])
            else:
                where, args = [], []
                terms = query_tokens(q) if is_token_query(q) else [q]
                for term in terms:
                    like = like_pattern(term)
                    where.append(
                        "(t.title LIKE ? ESCAPE '\\' "
                        "OR t.author LIKE ? ESCAPE '\\')")
                    args += [like, like]
                rows = self._query_merged(
                    f"""SELECT t.*, c.name AS category_name FROM topics t
                        LEFT JOIN categories c ON c.id=t.category_id
                        WHERE {' AND '.join(where)}
                        ORDER BY t.last_post_at DESC, t.id DESC LIMIT ?""",
                    args + [need])
        cutoff = (rows[-1].get("last_post_at") or "",
                  int(rows[-1]["id"])) if len(rows) >= need \
            and need > 0 else None
        buffered = []
        candidates = sorted(
            self.buffered_rows("topics"),
            key=lambda t: (t.get("last_post_at") or "", int(t["id"])),
            reverse=True)
        for topic in candidates:
            key = (topic.get("last_post_at") or "", int(topic["id"]))
            if cutoff is not None and key <= cutoff:
                break
            if q and not matches_query(q, topic.get("title"),
                                       topic.get("author")):
                continue
            buffered.append(topic)
            if len(buffered) >= need:
                break
        merged = self._merge_topics(rows, buffered)
        merged.sort(key=lambda t: (t.get("last_post_at") or "",
                                   int(t["id"])), reverse=True)
        return merged[offset:offset + limit]

    def trending_topics(self, limit: int = 15) -> list[dict]:
        """Most replied-to / viewed indexed topics (cache/DB only)."""
        buffered = self.buffered_rows("topics")
        rows = self._query_merged(
            """SELECT t.*, c.name AS category_name FROM topics t
               LEFT JOIN categories c ON c.id=t.category_id
               ORDER BY (t.replies * 10 + t.views) DESC,
                        t.last_post_at DESC, t.id DESC LIMIT ?""",
            [limit + len(buffered)])
        merged = self._merge_topics(rows, buffered)
        merged.sort(key=lambda t: (
            int(t.get("replies") or 0) * 10 + int(t.get("views") or 0),
            t.get("last_post_at") or "", int(t["id"])), reverse=True)
        return merged[:limit]

    def categories(self) -> list[dict]:
        rows = self._query_merged("SELECT * FROM categories")
        by_id = {int(c["id"]): c for c in rows}
        for category in self.buffered_rows("categories"):
            by_id[int(category["id"])] = self._overlay(
                by_id.get(int(category["id"])), category)
        return sorted(by_id.values(),
                      key=lambda c: (c.get("group_name") or "",
                                     c.get("name") or ""))

    def category(self, category_id: int) -> dict | None:
        rows = self._query_merged(
            "SELECT * FROM categories WHERE id=?", [category_id])
        with self._buffer_lock:
            buffered = self._buf_categories.get(category_id)
        if buffered:
            return self._overlay(rows[0] if rows else None, buffered)
        return rows[0] if rows else None

    def topics_in_category(self, category_id: int, limit: int = 50, offset: int = 0) -> list[dict]:
        buffered = [t for t in self.buffered_rows("topics")
                    if int(t.get("category_id") or 0) == category_id]
        rows = self._query_merged(
            """SELECT * FROM topics WHERE category_id=?
               ORDER BY sticky DESC, last_post_at DESC, id DESC LIMIT ?""",
            [category_id, limit + offset + len(buffered)],
        )
        merged = self._merge_topics(rows, buffered)
        merged.sort(key=lambda t: (int(bool(t.get("sticky"))),
                                   t.get("last_post_at") or "",
                                   int(t["id"])), reverse=True)
        return merged[offset:offset + limit]

    def topic(self, topic_id: int) -> dict | None:
        rows = self._query_merged(
            """SELECT t.*, c.name AS category_name FROM topics t
               LEFT JOIN categories c ON c.id=t.category_id WHERE t.id=?""",
            [topic_id])
        with self._buffer_lock:
            buffered = self._buf_topics.get(topic_id)
        if buffered:
            return self._merge_topics(rows, [buffered])[0]
        return rows[0] if rows else None

    def posts_in_topic(self, topic_id: int, limit: int = 200, offset: int = 0) -> list[dict]:
        buffered = [p for p in self.buffered_rows("posts")
                    if int(p.get("topic_id") or 0) == topic_id]
        rows = self._query_merged(
            f"""SELECT {self._POST_COLS} FROM posts p
                LEFT JOIN topics t ON t.id=p.topic_id
                LEFT JOIN categories c ON c.id=p.category_id
                WHERE p.topic_id=?
                ORDER BY p.position ASC, p.id ASC LIMIT ?""",
            [topic_id, limit + offset + len(buffered)],
        )
        merged = self._merge_posts(rows, buffered)
        merged.sort(key=lambda p: (int(p.get("position") or 0),
                                   int(p["id"])))
        return merged[offset:offset + limit]

    def post(self, post_id: int) -> dict | None:
        rows = self._query_merged(
            f"""SELECT {self._POST_COLS} FROM posts p
                LEFT JOIN topics t ON t.id=p.topic_id
                LEFT JOIN categories c ON c.id=p.category_id
                WHERE p.id=?""", [post_id])
        with self._buffer_lock:
            buffered = self._buf_posts.get(post_id)
        if buffered:
            return self._enrich_post(
                self._overlay(rows[0] if rows else None, buffered))
        return rows[0] if rows else None

    def count_posts_in_topic(self, topic_id: int) -> int:
        buffered_ids = {int(p["id"]) for p in self.buffered_rows("posts")
                        if int(p.get("topic_id") or 0) == topic_id}
        if not buffered_ids and not self._parallel_secondaries:
            rows = self.query(
                "SELECT COUNT(*) AS n FROM posts WHERE topic_id=?",
                [topic_id])
            return int(rows[0]["n"]) if rows else 0
        rows = self._query_merged(
            "SELECT id FROM posts WHERE topic_id=?", [topic_id])
        return len({int(r["id"]) for r in rows} | buffered_ids)

    def count_topics_in_category(self, category_id: int) -> int:
        buffered_ids = {int(t["id"]) for t in self.buffered_rows("topics")
                        if int(t.get("category_id") or 0) == category_id}
        if not buffered_ids and not self._parallel_secondaries:
            rows = self.query(
                "SELECT COUNT(*) AS n FROM topics WHERE category_id=?",
                [category_id])
            return int(rows[0]["n"]) if rows else 0
        rows = self._query_merged(
            "SELECT id FROM topics WHERE category_id=?", [category_id])
        return len({int(r["id"]) for r in rows} | buffered_ids)

    def stats(self) -> dict:
        # ONE query / ONE Turso round-trip. This used to be 7 sequential
        # queries and took ~4s live; admin stats polled it every 5s.
        degraded_error = ""
        try:
            if self._parallel_secondaries:
                # Categories/topics replicate to every shard: take
                # MAX counts (not sum), first last_run found.
                agg_sql = """SELECT
                    (SELECT COUNT(*) FROM categories) AS categories,
                    (SELECT COUNT(*) FROM topics) AS topics,
                    0 AS posts, 0 AS posts_with_bbcode,
                    0 AS authors, '' AS newest_post_at,
                    '' AS oldest_post_at"""
                agg_rows, run_rows = [], []
                for _i, rows_ in self._query_all_shards(agg_sql):
                    agg_rows.extend(rows_)
                for _i, rows_ in self._query_all_shards(
                        "SELECT * FROM scrape_runs "
                        "ORDER BY id DESC LIMIT 1"):
                    run_rows.extend(rows_)
                rows = [{
                    "categories": max(
                        (int(r.get("categories") or 0)
                         for r in agg_rows), default=0),
                    "topics": max(
                        (int(r.get("topics") or 0)
                         for r in agg_rows), default=0),
                    "posts": 0, "posts_with_bbcode": 0,
                    "authors": 0, "newest_post_at": "",
                    "oldest_post_at": ""}] if agg_rows else []
                last_run = run_rows[:1]
            else:
                rows, last_run = self.query_many([
                ("""SELECT
                    (SELECT COUNT(*) FROM categories) AS categories,
                    (SELECT COUNT(*) FROM topics) AS topics,
                    0 AS posts, 0 AS posts_with_bbcode,
                    0 AS authors, '' AS newest_post_at,
                    '' AS oldest_post_at""", []),
                ("SELECT * FROM scrape_runs ORDER BY id DESC LIMIT 1", []),
            ])
        except Exception as exc:
            # DB quota-blocked/down (and rollover exhausted or off):
            # degrade to the cached all-accounts count instead of
            # 500ing /api/stats and the homepage.
            degraded_error = str(exc)[:300]
            rows, last_run = [], []
        row = rows[0] if rows else {}
        # Posts indexed = cached sum across ALL Turso accounts
        # (background-refreshed every 15s), not just the active
        # account's count from the query above. The active count is
        # only a fallback before the first successful refresh.
        posts_count = self.posts_count_status(refresh_if_missing=True)
        posts_total = posts_count["total"]
        if posts_total is None:
            posts_total = int(row.get("posts") or 0)
        return {
            "backend": self.backend,
            "categories": int(row.get("categories") or 0),
            "topics": int(row.get("topics") or 0),
            "posts": int(posts_total),
            "posts_count": posts_count,
            "posts_per_account": posts_count["per_account"],
            "posts_count_updated_at": posts_count["updated_at"],
            "posts_count_stale": posts_count["stale"],
            "posts_count_error": posts_count["error"],
            "posts_count_refresh_seconds":
                posts_count["refresh_seconds"],
            "posts_with_bbcode": int(row.get("posts_with_bbcode") or 0),
            "authors": int(row.get("authors") or 0),
            "newest_post_at": row.get("newest_post_at") or "",
            "oldest_post_at": row.get("oldest_post_at") or "",
            "last_run": last_run[0] if last_run else None,
            "degraded": bool(degraded_error),
            "stats_error": degraded_error,
            # True once the FTS5 index is built; False means search
            # is on the LIKE fallback (see _init_fts).
            "search_fts": bool(self._fts_available),
        }
