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

Write buffering: scraped categories/topics/posts and scrape_state
checkpoints are buffered in memory (deduped by ID, last scrape wins)
and flushed to the database in one batch every DB_FLUSH_SECONDS
(default 60) instead of writing every page as it arrives. Flush also
happens early if the buffer hits its RAM caps (DB_BUFFER_MAX_ROWS /
DB_BUFFER_MAX_BYTES), on pause/shutdown/admin request, and before any
direct write (record_run, reset-cursors, schema) so a checkpoint can
never persist ahead of the rows it covers. The scraper updates the
latest-posts cache immediately, and reads below merge buffered rows,
so the UI sees new data at once; only durability lags up to a minute.
DB_FLUSH_SECONDS=0 disables buffering (write through immediately).

Set TURSO_DATABASE_URL (libsql://... or https://...) and
TURSO_AUTH_TOKEN to use Turso. Leave them unset for a local SQLite
file at DATABASE_PATH (default data/forum-index.db).
"""
from __future__ import annotations

import atexit
import concurrent.futures
import json
import os
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Sequence

from .config import CONFIG
from .searching import (fts_match_expr, is_token_query, like_pattern,
                        matches_query, query_tokens)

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
        return {"type": "integer", "value": str(int(value))}
    if isinstance(value, int):
        return {"type": "integer", "value": str(value)}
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

    def pipeline(self, statements: Sequence[tuple[str, Sequence[Any]]]) -> list[list[dict]]:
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
            with urllib.request.urlopen(req, timeout=30) as resp:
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
            1, min(int(getattr(config, "write_concurrency", 4) or 4), 16))
        self.write_batch_rows = max(
            1, min(int(getattr(config, "write_batch_rows", 50) or 50), 100))
        # Caps simultaneous Turso pipelines across ALL caller threads
        # (scraper writers + batch chunking + web reads of writes).
        self._pipeline_semaphore = threading.BoundedSemaphore(
            self.write_concurrency)
        # --- write buffer (see module docstring) ---
        # getattr default 0 keeps old Config-like test doubles on the
        # immediate-write behaviour they were written against; the real
        # Config defaults DB_FLUSH_SECONDS to 60.
        try:
            self.flush_seconds = max(
                0.0, min(float(getattr(config, "db_flush_seconds", 0) or 0),
                         3600.0))
        except (TypeError, ValueError):
            self.flush_seconds = 0.0
        self.buffer_max_rows = max(
            1, int(getattr(config, "db_buffer_max_rows", 20_000) or 20_000))
        self.buffer_max_bytes = max(
            1, int(getattr(config, "db_buffer_max_bytes", 67_108_864)
                   or 67_108_864))
        self._buffer_lock = threading.Lock()
        self._flush_lock = threading.Lock()
        self._buf_categories: dict[Any, dict] = {}
        self._buf_topics: dict[Any, dict] = {}
        self._buf_posts: dict[Any, dict] = {}
        self._buf_states: dict[str, str] = {}
        self._buf_sizes: dict[str, dict[Any, int]] = {
            "categories": {}, "topics": {}, "posts": {}, "states": {}}
        self._buffer_bytes = 0
        self._flushing = False
        self._flush_count = 0
        self._flushed_rows_total = 0
        self._last_flush_rows = 0
        self._last_flush_at = ""
        self._last_flush_reason = ""
        self._last_flush_error = ""
        self._last_cap_attempt = 0.0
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
        if config.using_turso:
            self.turso = TursoClient(config.turso_url, config.turso_token)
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
                target=self._flush_timer, name="db-flush-timer",
                daemon=True)
            self._flush_thread.start()
            # Last-resort durability on normal process exit; explicit
            # flush on pause/shutdown/admin is the primary path.
            atexit.register(self._flush_at_exit)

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
        number of distinct IDs accepted. Flushes early, synchronously
        in the caller (natural backpressure), if a RAM cap is hit."""
        rows = list(rows)
        if not rows:
            return 0
        if not self.buffering_enabled:
            return {"categories": self._write_categories,
                    "topics": self._write_topics,
                    "posts": self._write_posts}[table](rows)
        accepted: set = set()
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
                buffer[key] = row
                sizes[key] = self._row_bytes(row)
                self._buffer_bytes += sizes[key]
            over_cap = (self._buffered_count_locked()
                        >= self.buffer_max_rows
                        or self._buffer_bytes >= self.buffer_max_bytes)
            hard_over = (self._buffered_count_locked()
                         >= self.buffer_max_rows * 2
                         or self._buffer_bytes >= self.buffer_max_bytes * 2)
        if over_cap:
            # Throttle cap-flush retries after a failure so a Turso
            # outage is not hammered by every writer thread; the timer
            # and explicit flushes still retry. Past 2x cap, failing
            # loudly beats OOM on the 512 MB free tier.
            now = time.monotonic()
            if hard_over or now - self._last_cap_attempt >= min(
                    5.0, self.flush_seconds):
                self._last_cap_attempt = now
                try:
                    self.flush_buffer(reason="cap")
                except Exception:
                    if hard_over:
                        raise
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

    def flush_buffer(self, reason: str = "manual") -> dict:
        """Write every buffered row/state to the DB in one batch.

        Snapshot-swap: rows scraped while a flush is in flight land in
        a fresh buffer and are never lost or double-written. On
        failure the snapshot merges back (newer buffered rows win) and
        the error propagates; the timer retries next interval.
        Returns buffer stats after the flush."""
        if not self.buffering_enabled:
            return self.buffer_stats()
        with self._flush_lock:
            with self._buffer_lock:
                snapshot = (self._buf_categories, self._buf_topics,
                            self._buf_posts, self._buf_states,
                            self._buf_sizes)
                self._buf_categories, self._buf_topics = {}, {}
                self._buf_posts, self._buf_states = {}, {}
                self._buf_sizes = {"categories": {}, "topics": {},
                                   "posts": {}, "states": {}}
                self._buffer_bytes = 0
                self._flushing = True
            categories, topics, posts, states, _sizes = snapshot
            rows = (len(categories) + len(topics) + len(posts)
                    + len(states))
            try:
                if categories:
                    self._write_categories(list(categories.values()))
                if topics:
                    self._write_topics(list(topics.values()))
                if posts:
                    self._write_posts(list(posts.values()))
                if states:
                    self._write_states(states)
            except BaseException as exc:
                with self._buffer_lock:
                    for table, snap in (("categories", categories),
                                        ("topics", topics),
                                        ("posts", posts)):
                        buffer = self._buffer_table(table)
                        sizes = self._buf_sizes[table]
                        for key, row in snap.items():
                            if key not in buffer:
                                buffer[key] = row
                                sizes[key] = self._row_bytes(row)
                                self._buffer_bytes += sizes[key]
                    for key, value in states.items():
                        if key not in self._buf_states:
                            self._buf_states[key] = value
                            size = len(key.encode()) + len(
                                str(value).encode()) + 64
                            self._buf_sizes["states"][key] = size
                            self._buffer_bytes += size
                    self._flushing = False
                    self._last_flush_error = str(exc)
                raise
            with self._buffer_lock:
                self._flushing = False
                self._flush_count += 1
                self._flushed_rows_total += rows
                self._last_flush_rows = rows
                self._last_flush_at = utcnow()
                self._last_flush_reason = reason
                self._last_flush_error = ""
            # Next timer flush is one interval after this one, however
            # it was triggered (timer/cap/pause/admin/shutdown).
            self._flush_deadline = time.monotonic() + self.flush_seconds
            self._flush_wake.set()
            return self.buffer_stats()

    def _flush_timer(self) -> None:
        while not self._flush_stop.is_set():
            wait = max(0.05, self._flush_deadline - time.monotonic())
            self._flush_wake.wait(timeout=wait)
            self._flush_wake.clear()
            if self._flush_stop.is_set():
                return
            if time.monotonic() < self._flush_deadline:
                continue  # woken early by a manual flush; re-time
            self._flush_deadline = time.monotonic() + self.flush_seconds
            with self._buffer_lock:
                pending = self._buffered_count_locked()
            if pending:
                try:
                    self.flush_buffer(reason="timer")
                except Exception as exc:
                    print(f"db buffer flush failed (will retry): {exc}")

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
            "buffer_max_rows": self.buffer_max_rows,
            "buffer_max_bytes": self.buffer_max_bytes,
            "flushing": flushing,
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

    def _pipeline(self, statements):
        """One Turso pipeline, counted against the concurrency budget."""
        with self._pipeline_semaphore:
            return self.turso.pipeline(statements)

    # -- low level ------------------------------------------------------
    def query(self, sql: str, args: Sequence[Any] = ()) -> list[dict]:
        if self.turso:
            # Reads do not consume the write budget.
            return self.turso.pipeline([(sql, list(args))])[0]
        with self._lock:
            cur = self._sqlite.execute(sql, list(args))
            return [dict(row) for row in cur.fetchall()]

    def query_many(self, queries: Sequence[tuple[str, Sequence[Any]]]
                   ) -> list[list[dict]]:
        """Several reads in ONE Turso pipeline (one round-trip)."""
        if self.turso:
            return self.turso.pipeline(
                [(sql, list(args)) for sql, args in queries])
        return [self.query(sql, args) for sql, args in queries]

    def execute(self, sql: str, args: Sequence[Any] = ()) -> None:
        # Direct writes (record_run, reset-cursors, schema) flush the
        # buffer first so they can never persist ahead of buffered
        # rows/checkpoints or be overwritten by a later flush.
        self.flush_buffer(reason="direct-write")
        self._batch_direct([(sql, list(args))])

    def batch(self, statements: Sequence[tuple[str, Sequence[Any]]]) -> None:
        self.flush_buffer(reason="direct-write")
        self._batch_direct(statements)

    def _batch_direct(self, statements: Sequence[tuple[str, Sequence[Any]]]) -> None:
        """Batch writes with concurrent Turso pipelines.

        Statements are chunked (25/pipeline, modest request bodies) and
        the chunks are sent in parallel, bounded by the global pipeline
        semaphore. If one chunk fails the others may already have
        committed; every write here is an idempotent upsert and the
        scraper only checkpoints after batch() returns, so a retry is
        safe. SQLite runs one serialised transaction instead.
        """
        if not statements:
            return
        if self.turso:
            chunks = [
                [(sql, list(args)) for sql, args in statements[i:i + 25]]
                for i in range(0, len(statements), 25)
            ]
            if len(chunks) == 1:
                self._pipeline(chunks[0])
                return
            workers = min(self.write_concurrency, len(chunks))
            with concurrent.futures.ThreadPoolExecutor(
                    max_workers=workers,
                    thread_name_prefix="turso-write") as pool:
                futures = [pool.submit(self._pipeline, chunk)
                           for chunk in chunks]
                for future in concurrent.futures.as_completed(futures):
                    future.result()  # raise first failure; rest drained
            return
        with self._lock:
            try:
                self._sqlite.execute("BEGIN")
                for sql, args in statements:
                    self._sqlite.execute(sql, list(args))
                self._sqlite.commit()
            except Exception:
                self._sqlite.rollback()
                raise

    # -- multi-row upserts ------------------------------------------------
    def _upsert_rows(self, table: str, columns: Sequence[str],
                     rows: Sequence[Sequence[Any]], conflict: str) -> int:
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
        for i in range(0, len(unique), self.write_batch_rows):
            chunk = unique[i:i + self.write_batch_rows]
            sql = (f"INSERT INTO {table} ({cols}) VALUES "
                   + ",".join(one for _ in chunk)
                   + f" ON CONFLICT(id) DO UPDATE SET {conflict}")
            args: list[Any] = []
            for row in chunk:
                args.extend(row)
            statements.append((sql, args))
        self._batch_direct(statements)
        return len(unique)

    def init_schema(self) -> None:
        self.batch([(sql, []) for sql in SCHEMA])
        self._migrate()
        self._init_fts()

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

    def _write_categories(self, categories: Iterable[dict]) -> int:
        now = utcnow()
        rows = [
            [c["id"], c.get("name", ""), c.get("description", ""),
             c.get("group_name", ""), c.get("topic_count", 0),
             c.get("post_count", 0), c.get("last_post_at", ""),
             c.get("last_post_by", ""), now]
            for c in categories
        ]
        return self._upsert_rows(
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
               updated_at=excluded.updated_at""")

    def _write_topics(self, topics: Iterable[dict]) -> int:
        now = utcnow()
        rows = [
            [t["id"], t.get("category_id", 0), t.get("title", ""),
             t.get("author", ""), t.get("replies", 0), t.get("views", 0),
             int(bool(t.get("sticky"))), int(bool(t.get("closed"))),
             t.get("last_post_at", ""), t.get("last_post_by", ""), now]
            for t in topics
        ]
        return self._upsert_rows(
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
               scraped_at=excluded.scraped_at""")

    def _write_posts(self, posts: Iterable[dict]) -> int:
        now = utcnow()
        rows = [
            [p["id"], p.get("topic_id", 0), p.get("category_id", 0),
             p.get("author", ""), p.get("body_text", ""),
             p.get("body_bbcode", ""),
             p.get("created_at", ""), p.get("edited_at", ""),
             p.get("position", 0), now]
            for p in posts
        ]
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
               scraped_at=excluded.scraped_at""")

    # -- scrape state (resumable cursors) -------------------------------
    def get_state(self, key: str, default: str = "") -> str:
        # Buffered checkpoints overlay the DB: a cursor set seconds ago
        # reads back correctly before the next flush persists it.
        with self._buffer_lock:
            if key in self._buf_states:
                return self._buf_states[key]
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
            for row in self.query(
                    f"SELECT key, value FROM scrape_state WHERE key IN ({marks})",
                    chunk):
                out[row["key"]] = row["value"]
        with self._buffer_lock:
            for key in keys:
                if key in self._buf_states:
                    out[key] = self._buf_states[key]
        return out

    def set_states(self, states: dict[str, str]) -> None:
        """Buffer checkpoints; they flush with the rows they cover."""
        self._buffer_add_states(states)

    def _write_states(self, states: dict[str, str]) -> None:
        """Bulk cursor write in one batch (concurrent Turso pipelines)."""
        if not states:
            return
        now = utcnow()
        self._batch_direct([
            ("""INSERT INTO scrape_state(key,value,updated_at) VALUES(?,?,?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value,
                updated_at=excluded.updated_at""", [key, value, now])
            for key, value in states.items()
        ])

    def topics_with_posts(self, topic_ids: Sequence[int]) -> set[int]:
        """Which of these topics already have indexed posts (one query)."""
        out: set[int] = set()
        ids = list(dict.fromkeys(int(t) for t in topic_ids))
        for i in range(0, len(ids), 200):
            chunk = ids[i:i + 200]
            marks = ",".join("?" * len(chunk))
            for row in self.query(
                    f"SELECT DISTINCT topic_id FROM posts "
                    f"WHERE topic_id IN ({marks})", chunk):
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

    def record_run(self, mode: str, started: str, pages: int, topics: int,
                   posts: int, errors: int, note: str = "") -> None:
        self.execute(
            """INSERT INTO scrape_runs(started_at,finished_at,mode,pages,topics,posts,errors,note)
               VALUES(?,?,?,?,?,?,?,?)""",
            [started, utcnow(), mode, pages, topics, posts, errors, note[:500]],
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
        rows = self.query(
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
        """Top `fetch` matching DB rows, newest first (no buffer)."""
        filters, filter_args = [], []
        if author:
            filters.append("p.author = ?")
            filter_args.append(author)
        if category_id:
            filters.append("p.category_id = ?")
            filter_args.append(category_id)
        if q and is_token_query(q) and self._fts_available is not False:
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
                return self.query(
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
                if self._fts_missing(exc):
                    self._fts_available = False
                    self._fts_error = str(exc)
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
        return self.query(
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
                rows = self.query(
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
                rows = self.query(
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
                rows = self.query(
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
        rows = self.query(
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
        rows = self.query("SELECT * FROM categories")
        by_id = {int(c["id"]): c for c in rows}
        for category in self.buffered_rows("categories"):
            by_id[int(category["id"])] = self._overlay(
                by_id.get(int(category["id"])), category)
        return sorted(by_id.values(),
                      key=lambda c: (c.get("group_name") or "",
                                     c.get("name") or ""))

    def category(self, category_id: int) -> dict | None:
        rows = self.query("SELECT * FROM categories WHERE id=?", [category_id])
        with self._buffer_lock:
            buffered = self._buf_categories.get(category_id)
        if buffered:
            return self._overlay(rows[0] if rows else None, buffered)
        return rows[0] if rows else None

    def topics_in_category(self, category_id: int, limit: int = 50, offset: int = 0) -> list[dict]:
        buffered = [t for t in self.buffered_rows("topics")
                    if int(t.get("category_id") or 0) == category_id]
        rows = self.query(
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
        rows = self.query(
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
        rows = self.query(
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
        rows = self.query(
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
        if not buffered_ids:
            rows = self.query(
                "SELECT COUNT(*) AS n FROM posts WHERE topic_id=?",
                [topic_id])
            return int(rows[0]["n"]) if rows else 0
        rows = self.query(
            "SELECT id FROM posts WHERE topic_id=?", [topic_id])
        return len({int(r["id"]) for r in rows} | buffered_ids)

    def count_topics_in_category(self, category_id: int) -> int:
        buffered_ids = {int(t["id"]) for t in self.buffered_rows("topics")
                        if int(t.get("category_id") or 0) == category_id}
        if not buffered_ids:
            rows = self.query(
                "SELECT COUNT(*) AS n FROM topics WHERE category_id=?",
                [category_id])
            return int(rows[0]["n"]) if rows else 0
        rows = self.query(
            "SELECT id FROM topics WHERE category_id=?", [category_id])
        return len({int(r["id"]) for r in rows} | buffered_ids)

    def stats(self) -> dict:
        # ONE query / ONE Turso round-trip. This used to be 7 sequential
        # queries and took ~4s live; admin stats polled it every 5s.
        rows, last_run = self.query_many([
            ("""SELECT
                (SELECT COUNT(*) FROM categories) AS categories,
                (SELECT COUNT(*) FROM topics) AS topics,
                (SELECT COUNT(*) FROM posts) AS posts,
                (SELECT COUNT(*) FROM posts
                 WHERE body_bbcode<>'') AS posts_with_bbcode,
                (SELECT COUNT(DISTINCT author) FROM posts
                 WHERE author<>'') AS authors,
                (SELECT MAX(created_at) FROM posts) AS newest_post_at,
                (SELECT MIN(created_at) FROM posts
                 WHERE created_at<>'') AS oldest_post_at""", []),
            ("SELECT * FROM scrape_runs ORDER BY id DESC LIMIT 1", []),
        ])
        row = rows[0] if rows else {}
        return {
            "backend": self.backend,
            "categories": int(row.get("categories") or 0),
            "topics": int(row.get("topics") or 0),
            "posts": int(row.get("posts") or 0),
            "posts_with_bbcode": int(row.get("posts_with_bbcode") or 0),
            "authors": int(row.get("authors") or 0),
            "newest_post_at": row.get("newest_post_at") or "",
            "oldest_post_at": row.get("oldest_post_at") or "",
            "last_run": last_run[0] if last_run else None,
            # True once the FTS5 index is built; False means search
            # is on the LIKE fallback (see _init_fts).
            "search_fts": bool(self._fts_available),
        }
