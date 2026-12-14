"""Website: clean dark UI + JSON API, stdlib http.server only.

Routes:
  /                     latest feed + stats + categories
  /search?q=&author=&category=   search posts (cache + buffer + DB merged)
  /topics?q=            search topics
  /categories           browse categories
  /category/{id}        topics in a category
  /topic/{id}           indexed posts in a topic
  /stats                index statistics
  /api/latest /api/search /api/categories /api/stats   JSON
  /health               UptimeRobot ping target
  POST /admin/scrape    trigger a latest scrape (needs SCRAPE_TOKEN)
"""
from __future__ import annotations

import gzip
import hashlib
import hmac
import html
import json
import secrets
import time
import mimetypes
import os
import inspect
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, urlparse

from .bbcode import bbcode_to_html
from .cache import LatestPostsCache
from .config import CONFIG
from .db import Database, utcnow

# Client went away mid-request/response. On Windows an aborted
# connection raises ConnectionAbortedError (WinError 10053) instead of
# BrokenPipeError; all three are routine (tab closed, reload, VPN
# drop) and must never surface as a traceback.
CLIENT_DISCONNECT_ERRORS = (BrokenPipeError, ConnectionAbortedError,
                            ConnectionResetError)

CSS = """
:root{--bg:#0b0e14;--panel:#121826;--panel2:#171f31;--text:#e6ebf5;--muted:#93a1b8;
--accent:#4da3ff;--accent2:#ffb84d;--border:#232d42}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);
font:15px/1.55 -apple-system,'Segoe UI',Roboto,Helvetica,Arial,sans-serif}
a{color:var(--accent);text-decoration:none}a:hover{text-decoration:underline}
header{background:var(--panel);border-bottom:1px solid var(--border);
padding:14px 20px;display:flex;gap:18px;align-items:center;flex-wrap:wrap}
header .logo{font-size:19px;font-weight:700;color:var(--text)}
header nav a{margin-right:14px;color:var(--muted)}
main{max-width:980px;margin:0 auto;padding:20px}
.card{background:var(--panel);border:1px solid var(--border);border-radius:10px;
padding:14px 16px;margin:0 0 12px}
.meta{color:var(--muted);font-size:13px}
.title{font-weight:650;font-size:16px}
.body{white-space:pre-wrap;word-break:break-word;margin-top:6px;color:#cfd8e8}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px}
.stat{background:var(--panel);border:1px solid var(--border);border-radius:10px;padding:14px}
.stat b{font-size:24px;display:block}
input,select,button{background:var(--panel2);color:var(--text);
border:1px solid var(--border);border-radius:8px;padding:9px 12px;font-size:15px}
button{background:var(--accent);color:#06101f;font-weight:650;cursor:pointer;border:0}
form.search{display:flex;gap:8px;flex-wrap:wrap;margin:0 0 16px}
form.search input[type=search]{flex:1;min-width:220px}
.badge{display:inline-block;background:var(--panel2);border:1px solid var(--border);
border-radius:999px;padding:1px 9px;font-size:12px;color:var(--muted);margin-right:6px}
footer{color:var(--muted);text-align:center;padding:24px;font-size:13px}
mark{background:#5a4a12;color:#ffe9a8;border-radius:2px}
.bb-quote{border-left:4px solid var(--accent);background:var(--panel2);
border-radius:0 8px 8px 0;margin:8px 0;padding:8px 12px}
.bb-cite{color:var(--muted);font-size:12px;font-weight:650;margin-bottom:4px}
.bb-code,.bb-scratchblocks{background:#05080f;border:1px solid var(--border);
border-radius:8px;margin:8px 0;overflow:hidden}
.bb-label{color:var(--muted);font-size:11px;font-weight:650;letter-spacing:.05em;
padding:4px 10px;border-bottom:1px solid var(--border);text-transform:uppercase}
.bb-code pre,.bb-scratchblocks pre{margin:0;padding:10px;overflow-x:auto;
font:13px/1.5 ui-monospace,Menlo,Consolas,monospace;white-space:pre}
.bb-img{max-width:100%;max-height:384px;border-radius:8px;margin:6px 0}
.bb-spoiler{border:1px solid var(--border);border-radius:8px;padding:6px 10px;margin:8px 0}
.body ul,.body ol{margin:6px 0;padding-left:22px}
"""


def esc(value) -> str:
    return html.escape(str(value if value is not None else ""), quote=True)


def highlight(text: str, q: str) -> str:
    safe = esc(text)
    if q:
        safe = re.sub(re.escape(esc(q)), lambda m: f"<mark>{m.group(0)}</mark>",
                      safe, flags=re.I)
    return safe


def excerpt(text: str, limit: int = 600) -> str:
    text = (text or "").strip()
    return text if len(text) <= limit else text[:limit].rstrip() + "…"


class App:
    """Holds db + cache + optional background scraper for the handler."""

    def __init__(self, db: Database, cache: LatestPostsCache, scraper_factory=None):
        self.db = db
        self.cache = cache
        self.scraper_factory = scraper_factory
        self._scraping = threading.Lock()
        # Admin req/s persists in the DB (scrape_state) across restarts;
        # SCRAPE_RPS env is the default (50, cap 100). Only values
        # saved by the current admin flow count: they carry
        # admin_rps_version=3. Older persisted values (v2/no marker,
        # saved under the old 10 req/s default) are ignored, so
        # raising the default actually takes effect on the live
        # service instead of being silently overridden forever by
        # the old persisted value. Re-saving in admin re-persists.
        self.rps = CONFIG.scrape_rps
        self.rps_source = "env_default"
        try:
            if db.get_state("admin_rps_version", "") == "3":
                saved = db.get_state("admin_rps", "")
                if saved:
                    self.rps = max(0.2, min(float(saved), 100.0))
                    self.rps_source = "admin"
        except Exception:
            pass
        self.current_scraper = None
        self.scraper_mode = ""
        self.scraper_started_at = ""
        self._login_attempts = []
        # TTL caches: page loads must never wait on bursts of Turso
        # queries (stats alone was 7 sequential queries, ~4s live).
        self._stats_cache = (0.0, None)
        self._categories_cache = (0.0, None)
        self._cache_lock = threading.Lock()
        # Lifecycle: backfill -> wait -> reindex -> wait -> loop.
        self.lifecycle = {"running": False, "phase": "idle",
                          "phase_started_at": "", "next_run_at": "",
                          "backfill": None, "last_error": "",
                          "cycles": 0, "retry_attempt": 0,
                          "cpu_fraction": getattr(
                              CONFIG, "scrape_cpu_fraction", 0.7),
                          "cpu_mode": "backfill"}
        self._lifecycle_stop = threading.Event()
        self._lifecycle_thread = None
        # Background (non-lifecycle) scrape retry: a Turso/VPN write
        # timeout must resume, never end the thread. Pause/stop sets
        # this; trigger/start clears it. Delays are attributes so
        # tests can shrink them.
        self._background_stop = threading.Event()
        self.background_retry_delays = (5, 10, 20, 30, 60)
        self.lifecycle_retry_delays = (5, 10, 20, 30, 60)
        self._watchdog_stop = threading.Event()
        self._watchdog_thread = None
        # Priority plain-text endpoints: immutable in-memory snapshot
        # (count_bytes, pps_bytes), refreshed by ONE background
        # thread. Request path reads this tuple reference only --
        # no DB, no locks, no computation -- so phone-widget polls
        # stay fast even when the scraper saturates the 0.15 CPU
        # and other routes queue (the 503/HTML-in-notification bug).
        self._priority_snapshot = (b"0", b"0", b'{"ok": true}')
        self._priority_thread = None
        self._priority_stop = threading.Event()
        # Shed non-priority web work beyond this concurrency so
        # search/stats bursts cannot starve the priority routes.
        self._web_slots = threading.BoundedSemaphore(16)

    def set_rps(self, rps: float) -> dict:
        """Apply + persist the admin req/s setting.

        Live path: slider -> POST /api/admin/config -> here ->
        current scraper's shared RateLimiter.set_rps() (wakes every
        fetch worker immediately) and self.rps, which every future
        scraper/lifecycle phase is constructed with. Persisted to
        scrape_state so it survives restarts/redeploys.
        """
        self.rps = max(0.2, min(float(rps), 100.0))
        self.rps_source = "admin"
        if self.current_scraper is not None:
            self.current_scraper.fetcher.limiter.set_rps(self.rps)
        persisted = True
        persist_error = ""
        try:
            # Version marker first-class: startup only honours
            # admin_rps when admin_rps_version=3 (see __init__), so
            # stale pre-migration values can never override this.
            self.db.set_state("admin_rps", str(self.rps), immediate=True)
            self.db.set_state("admin_rps_version", "3", immediate=True)
        except Exception as exc:
            persisted = False
            persist_error = str(exc)
        status = self.rps_status()
        status["ok"] = True
        status["persisted"] = persisted
        if persist_error:
            status["persist_error"] = persist_error
        return status

    def posts_per_second(self) -> float:
        """Posts/sec, never 0 while scraping: DB live-total delta /
        recent new-post activity first; if that is flat but the
        scraper is measurably fetching, fall back to measured
        req/s x posts-per-page."""
        rate = None
        if hasattr(self.db, "posts_per_second"):
            try:
                rate = self.db.posts_per_second()
            except Exception:
                rate = None
        if rate:
            return float(rate)
        scraper = self.current_scraper
        if scraper is not None:
            limiter = getattr(getattr(scraper, "fetcher", None),
                              "limiter", None)
            measured = 0.0
            if limiter is not None and hasattr(limiter, "measured_rps"):
                measured = max(limiter.measured_rps(10.0),
                               limiter.measured_rps(60.0))
            if measured > 0:
                per_page = getattr(scraper, "posts_per_page", 20) or 20
                return float(measured) * float(per_page)
        return float(rate or 0.0)

    def refresh_priority_snapshot(self) -> tuple:
        """Recompute count/pps bytes (background thread only)."""
        total = 0
        rate = None
        try:
            if hasattr(self.db, "posts_count_status"):
                status = self.db.posts_count_status() or {}
                total = int(status.get("total") or 0)
                rate = status.get("posts_per_second")
        except Exception:
            pass
        if not rate:
            try:
                rate = self.posts_per_second()
            except Exception:
                rate = 0.0
        text = f"{float(rate or 0.0):.2f}".rstrip("0").rstrip(".")
        try:
            buffer = self.db.buffer_stats()
            health = {"ok": True, **self.cache.stats(),
                      "backend": self.db.backend,
                      "buffered_total": buffer["buffered_total"],
                      "last_flush_at": buffer["last_flush_at"],
                      "posts": total,
                      "posts_per_second": float(rate or 0.0),
                      "scraper_phase": self.lifecycle.get("phase"),
                      "scraper_running": bool(
                          self.lifecycle.get("running"))}
            health_b = json.dumps(health).encode()
        except Exception:
            health_b = b'{"ok": true}'
        self._priority_snapshot = (
            str(total).encode(), (text or "0").encode(), health_b)
        return self._priority_snapshot

    def priority_snapshot(self) -> tuple:
        """Lock-free read: atomic tuple reference swap."""
        return self._priority_snapshot

    def start_priority_snapshot(self) -> None:
        if self._priority_thread is not None:
            return
        self.refresh_priority_snapshot()
        def _loop():
            try:
                os.nice(-5)  # best effort; unprivileged may refuse
            except Exception:
                pass
            while not self._priority_stop.wait(0.5):
                try:
                    self.refresh_priority_snapshot()
                except Exception:
                    pass
        self._priority_thread = threading.Thread(
            target=_loop, daemon=True, name="priority-endpoints")
        self._priority_thread.start()

    def rps_status(self) -> dict:
        limiter = (self.current_scraper.fetcher.limiter
                   if self.current_scraper is not None else None)
        return {
            "rps": limiter.rps if limiter else self.rps,  # effective
            "rps_configured": self.rps,
            "rps_source": self.rps_source,
            "rps_measured": limiter.measured_rps(10.0) if limiter else 0.0,
            "rps_measured_60s": limiter.measured_rps(60.0) if limiter else 0.0,
            "rps_total_requests": limiter.total_grants if limiter else 0,
        }

    def flush_buffer(self, reason: str = "admin") -> dict:
        """Flush buffered scraped rows to Turso/SQLite now (admin
        button / pause / shutdown). Stats caches invalidate so admin
        and public counts reflect the flushed rows immediately."""
        stats = self.db.flush_buffer(reason=reason)
        self._invalidate_caches()
        return stats

    def flush_buffer_async(self, reason: str = "admin") -> dict:
        """Queue an async drain (admin Flush button): returns at once,
        progress shows in db_buffer.flush_progress. Pause/shutdown
        keep the synchronous flush_buffer above."""
        stats = self.db.request_flush_async(reason=reason)
        self._invalidate_caches()
        return stats

    def refresh_cache(self) -> int:
        """Fill the cache with the newest posts until its byte budget
        (CACHE_MB, default 100 MB) is full — no post-count cap, as
        many latest posts as fit. Pages of 5,000 are pulled from the
        DB into a fresh cache, then swapped in atomically so the UI
        never sees a half-filled cache."""
        # NEVER flush synchronously here (phase-end/admin/startup
        # path): queue an async drain and build from DB + the
        # current cache snapshot, so buffered-but-unflushed newest
        # posts survive the swap. Fetchers/writers never wait on
        # Turso for a cache refresh.
        try:
            self.db.request_flush_async(reason="cache_refresh")
        except Exception:
            pass
        fresh = LatestPostsCache(self.cache.max_bytes,
                                 self.cache.body_chars)
        offset = 0
        while True:
            posts = self.db.latest_posts_page(limit=5_000, offset=offset)
            if not posts:
                break
            retained = fresh.add(posts)
            offset += len(posts)
            if retained == 0 or len(posts) < 5_000:
                break  # budget full of newer posts, or DB exhausted
        try:
            fresh_ids = {int(p["id"]) for p in fresh.snapshot()}
            missing = [p for p in self.cache.snapshot()
                       if int(p["id"]) not in fresh_ids]
            if missing:
                fresh.add(missing)
        except Exception:
            pass
        return self.cache.adopt(fresh, refreshed_at=utcnow())

    def search_posts(self, q: str = "", author: str = "",
                     category_id: int = 0, limit: int = 50,
                     offset: int = 0) -> list[dict]:
        """Search cache + write buffer + entire DB, merged/deduped,
        newest first, with consistent pagination.

        The DB (which itself merges the write buffer) is ALWAYS
        searched -- previously a cache page full of matches
        short-circuited it, hiding older DB-only posts and making
        offset pages (DB-only) inconsistent with page 1. Fetching
        the top (limit+offset) from each source is sufficient: any
        post in the merged top N ranks in the top N of its source.
        DB copies win dedupe (cache bodies are truncated). When the
        DB fills the page, the cache scan stops at that page's
        oldest post, which cannot be displaced by older cache rows.
        """
        need = limit + offset
        try:
            db_posts = self.db.search_posts(q, author, category_id, need, 0)
        except Exception:
            # DB quota-blocked/down: serve cache+buffer only
            # instead of 500ing search.
            db_posts = []
        cutoff = None
        if need > 0 and len(db_posts) >= need:
            oldest = db_posts[-1]
            cutoff = (oldest.get("created_at") or "", int(oldest["id"]))
        cached = self.cache.search(q, author, category_id, need,
                                   stop_before_key=cutoff)
        by_id = {int(p["id"]): p for p in cached}
        by_id.update({int(p["id"]): p for p in db_posts})
        merged = sorted(
            by_id.values(),
            key=lambda p: (p.get("created_at") or "", int(p["id"])),
            reverse=True)
        return merged[offset:offset + limit]

    def _lifecycle_progress(self, stats: dict) -> dict:
        backfill = self.lifecycle.get("backfill") or {}
        total = backfill.get("categories") or stats.get("categories") or 0
        done = backfill.get("done") or 0
        return {
            "categories_done": done,
            "categories_total": total,
            "percent": round(100 * done / total, 1) if total else 0,
            "posts_indexed": stats.get("posts", 0),
            "topics_indexed": stats.get("topics", 0),
        }

    def cached_stats(self, force: bool = False) -> dict:
        ttl = getattr(CONFIG, "stats_cache_seconds", 15)
        now = time.monotonic()
        with self._cache_lock:
            at, value = self._stats_cache
            cached = dict(value) if value is not None else None
            fresh = cached is not None and not force and now - at < ttl
        if not fresh:
            cached = self.db.stats()
            with self._cache_lock:
                self._stats_cache = (now, cached)
            cached = dict(cached)
        # Overlay the all-accounts posts count on EVERY response:
        # it refreshes in the background every 15s, while the rest
        # of stats is TTL-cached for 60s -- without this overlay
        # "posts indexed" looked frozen for a minute at a time.
        if hasattr(self.db, "posts_count_status"):
            count = self.db.posts_count_status(
                refresh_if_missing=True)
            if count.get("total") is not None:
                cached["posts"] = int(count["total"])
            cached["posts_count"] = count
            cached["posts_per_account"] = count["per_account"]
            cached["posts_count_updated_at"] = count["updated_at"]
            cached["posts_count_stale"] = count["stale"]
            cached["posts_count_error"] = count["error"]
            cached["posts_count_refresh_seconds"] = \
                count["refresh_seconds"]
            cached["posts_per_second"] = self.posts_per_second()
        return cached

    def cached_categories(self, force: bool = False) -> list:
        now = time.monotonic()
        with self._cache_lock:
            at, value = self._categories_cache
            if value is not None and not force and now - at < 60:
                return list(value)
        value = self.db.categories()
        with self._cache_lock:
            self._categories_cache = (now, value)
        return list(value)

    def _invalidate_caches(self) -> None:
        with self._cache_lock:
            self._stats_cache = (0.0, None)
            self._categories_cache = (0.0, None)

    def _set_phase(self, phase: str, **extra) -> None:
        self.lifecycle.update({"phase": phase,
                               "phase_started_at": utcnow(), **extra})
        try:
            self.db.set_states({
                "lifecycle_phase": phase,
                "lifecycle_phase_started_at": self.lifecycle["phase_started_at"],
                "lifecycle_next_run_at": self.lifecycle.get("next_run_at", ""),
            })
        except Exception:
            pass

    def _cpu_fraction_for_mode(self, mode: str) -> float:
        """70% of cores (30% reserved for web) in every phase.

        SCRAPE_CPU_FRACTION is the backfill fraction (default 1.0);
        SCRAPE_CPU_FRACTION_AFTER_BACKFILL (default 0.7) applies to
        reindex/latest/sample. 0 disables the pool in every phase
        (Render free / small CPU)."""
        backfill = getattr(CONFIG, "scrape_cpu_fraction", 0.7)
        if backfill <= 0:
            return 0.0
        if mode == "backfill":
            return backfill
        return getattr(CONFIG, "scrape_cpu_fraction_after_backfill", 0.3)

    def _make_scraper(self, mode: str):
        """Construct a scraper for a phase, tolerating factories that
        only accept some of (rps, cpu_fraction, cpu_mode)."""
        wanted = {"rps": self.rps,
                  "cpu_fraction": self._cpu_fraction_for_mode(mode),
                  "cpu_mode": mode}
        try:
            params = inspect.signature(self.scraper_factory).parameters
        except (TypeError, ValueError):
            params = {}
        if any(p.kind == inspect.Parameter.VAR_KEYWORD
               for p in params.values()):
            return self.scraper_factory(**wanted)
        return self.scraper_factory(
            **{k: v for k, v in wanted.items() if k in params})

    def _retry_delay(self, delays, attempt: int) -> float:
        if not delays:
            return 0.0
        return delays[min(attempt, len(delays) - 1)]

    def _run_phase(self, mode: str) -> bool:
        """Run one scrape phase under the scrape lock. False if busy."""
        if not self._scraping.acquire(blocking=False):
            return False
        self.scraper_mode = mode
        self.scraper_started_at = utcnow()
        self.current_scraper = None
        self.lifecycle["cpu_fraction"] = self._cpu_fraction_for_mode(mode)
        self.lifecycle["cpu_mode"] = mode
        try:
            scraper = self._make_scraper(mode)
            self.current_scraper = scraper
            if mode == "backfill":
                scraper.run_backfill()
                try:
                    self.lifecycle["backfill"] = scraper.backfill_status()
                except Exception as exc:
                    # Status read timed out: keep the last known
                    # status; lifecycle retries and re-reads it.
                    self.lifecycle["last_error"] = str(exc)
                    print(f"backfill status read failed, will retry: {exc}")
            elif mode == "reindex":
                scraper.run_reindex()
            elif mode == "sample":
                scraper.run_sample()
            else:
                scraper.run_latest()
            # End of a scrape phase: queue an async drain instead of
            # synchronously flushing everything here -- a Turso/VPN
            # timeout in that drain used to abort the phase. Failed
            # rows stay buffered; the flush worker retries them and
            # checkpoints only persist once their rows commit.
            try:
                self.db.request_flush_async(reason="phase-end")
            except Exception as exc:
                print(f"db buffer flush queue at phase end failed: {exc}")
            try:
                self.refresh_cache()
            except Exception as exc:
                print(f"cache refresh at phase end failed: {exc}")
            self._invalidate_caches()
            return True
        finally:
            scraper = self.current_scraper
            self.current_scraper = None
            self.scraper_mode = ""
            if scraper is not None and hasattr(scraper, "close"):
                try:
                    scraper.close()  # stop worker pool (100% backfill / 70% after)
                except Exception:
                    pass
            self._scraping.release()

    def start_lifecycle(self) -> bool:
        if getattr(CONFIG, "site_only", False):
            return False  # Render site-only; local binary scrapes
        if not self.scraper_factory or self.lifecycle["running"]:
            return False
        self._lifecycle_stop.clear()
        self._background_stop.clear()
        self.lifecycle["running"] = True
        self._lifecycle_thread = threading.Thread(
            target=self._lifecycle_loop, daemon=True, name="scrape-lifecycle")
        self._lifecycle_thread.start()
        return True

    def start_watchdog(self) -> bool:
        """Keep the lifecycle alive: restart it if the thread dies
        (crash, Render sleep/wake, unexpected exit). Checkpoints in
        scrape_state make every restart resume, never restart-from-zero
        unless cursors were reset."""
        if self._watchdog_thread and self._watchdog_thread.is_alive():
            return False
        self._watchdog_stop.clear()
        def watch():
            while not self._watchdog_stop.wait(5):
                thread = self._lifecycle_thread
                if not self.lifecycle["running"] or thread is None \
                        or not thread.is_alive():
                    print("watchdog: lifecycle not running, restarting")
                    self.lifecycle["running"] = False
                    self.lifecycle["restarts"] = \
                        self.lifecycle.get("restarts", 0) + 1
                    self._lifecycle_stop.clear()
                    self.start_lifecycle()
        self._watchdog_thread = threading.Thread(
            target=watch, daemon=True, name="scrape-watchdog")
        self._watchdog_thread.start()
        return True

    def stop_lifecycle(self) -> bool:
        was = self.lifecycle["running"]
        self._watchdog_stop.set()
        self._lifecycle_stop.set()
        self._background_stop.set()
        self.pause_scrape()  # also flushes the write buffer
        self.lifecycle["running"] = False
        self._set_phase("stopped", next_run_at="")
        return was

    def _lifecycle_loop(self) -> None:
        """Backfill all -> wait -> reindex newest -> wait -> forever.

        A failed phase (Turso/VPN write timeout, fetch outage) NEVER
        ends this loop: it backs off and resumes from checkpoints.
        Scraper capped at 70% CPU, web reserved (see
        _cpu_fraction_for_mode)."""
        interval = getattr(self, "reindex_interval_seconds", None) or max(60, getattr(CONFIG, "reindex_interval_minutes", 30) * 60)
        try:
            while not self._lifecycle_stop.is_set():
                # Phase 1: backfill until every category cursor is done.
                attempt = 0
                while not self._lifecycle_stop.is_set():
                    self._set_phase("backfilling", next_run_at="")
                    try:
                        ran = self._run_phase("backfill")
                        error = ""
                    except Exception as exc:
                        error = str(exc)
                        self.lifecycle["last_error"] = error
                        print(f"lifecycle backfill failed, will resume: {exc}")
                        ran = False
                    status = self.lifecycle.get("backfill") or {}
                    if status.get("complete"):
                        self.lifecycle["last_error"] = ""
                        self.lifecycle["retry_attempt"] = 0
                        break
                    if self._lifecycle_stop.is_set():
                        break
                    # Incomplete / busy / timed out: back off, then
                    # resume from checkpoints instead of crashing or
                    # hammering Scratch/Turso.
                    delay = self._retry_delay(
                        self.lifecycle_retry_delays, attempt)
                    if ran and not error:
                        delay = max(delay, 60)  # clean incomplete pass
                    attempt += 1
                    self.lifecycle["retry_attempt"] = attempt
                    self._set_phase("waiting_to_resume_backfill")
                    self._lifecycle_stop.wait(delay)
                if self._lifecycle_stop.is_set():
                    break
                # Phase 2: wait, then incremental reindex from the
                # newest end. A failed reindex retries with backoff
                # instead of waiting a whole interval (or dying).
                while not self._lifecycle_stop.is_set():
                    nxt = time.strftime(
                        "%Y-%m-%d %H:%M:%S",
                        time.gmtime(time.time() + interval))
                    self._set_phase("waiting", next_run_at=nxt)
                    if self._lifecycle_stop.wait(interval):
                        break
                    attempt = 0
                    while not self._lifecycle_stop.is_set():
                        self._set_phase("reindexing", next_run_at="")
                        try:
                            ran = self._run_phase("reindex")
                        except Exception as exc:
                            self.lifecycle["last_error"] = str(exc)
                            print(f"lifecycle reindex failed, "
                                  f"will resume: {exc}")
                            ran = False
                        if ran:
                            self.lifecycle["cycles"] += 1
                            self.lifecycle["last_error"] = ""
                            self.lifecycle["retry_attempt"] = 0
                            break
                        delay = self._retry_delay(
                            self.lifecycle_retry_delays, attempt)
                        attempt += 1
                        self.lifecycle["retry_attempt"] = attempt
                        self._set_phase("waiting_to_resume_reindex")
                        if self._lifecycle_stop.wait(delay):
                            break
        except Exception as exc:  # last resort: watchdog restarts us
            self.lifecycle["last_error"] = str(exc)
            print(f"lifecycle loop error, watchdog will restart: {exc}")
        finally:
            self.lifecycle["running"] = False
            if self.lifecycle["phase"] != "stopped":
                self._set_phase("idle", next_run_at="")

    def trigger_scrape(self, mode: str = "latest") -> bool:
        if getattr(CONFIG, "site_only", False):
            return False
        if mode == "lifecycle":
            return self.start_lifecycle()
        if not self.scraper_factory or self.scraping:
            return False
        self._background_stop.clear()
        def work():
            # Retry/resume forever (until pause/stop): a Turso/VPN
            # write timeout mid-scrape must not kill the background
            # scrape -- checkpoints/buffered rows make rerunning safe.
            attempt = 0
            while not self._background_stop.is_set():
                try:
                    if self._run_phase(mode):
                        if mode == "backfill" and not (
                                self.lifecycle.get("backfill") or {}
                                ).get("complete"):
                            error = "backfill incomplete, resuming"
                        else:
                            self.lifecycle["last_error"] = ""
                            self.lifecycle["retry_attempt"] = 0
                            return
                    else:
                        error = "scrape busy"
                except Exception as exc:
                    error = str(exc)
                    print(f"background scrape failed, will resume: {exc}")
                self.lifecycle["last_error"] = error
                delay = self._retry_delay(
                    self.background_retry_delays, attempt)
                attempt += 1
                self.lifecycle["retry_attempt"] = attempt
                if self._background_stop.wait(delay):
                    return
        threading.Thread(target=work, daemon=True,
                         name=f"background-scrape-{mode}").start()
        return True

    def pause_scrape(self) -> bool:
        self._background_stop.set()  # stop background retry loop too
        paused = False
        if self.current_scraper is not None:
            self.current_scraper.stop()
            paused = True
        # Pause means persist now, not at the next 60s timer. Rows
        # still in flight land in the buffer and flush at phase end.
        try:
            self.flush_buffer(reason="pause")
        except Exception as exc:
            print(f"db buffer flush on pause failed: {exc}")
        return paused

    @property
    def scraping(self) -> bool:
        return self._scraping.locked()

    # -- admin auth: password from env only, HMAC session token ----------
    def _admin_secret(self) -> bytes:
        base = CONFIG.admin_session_secret or CONFIG.admin_password
        return hashlib.sha256(("sfi-admin:" + base).encode()).digest()

    def check_admin_password(self, password: str) -> bool:
        if not CONFIG.admin_password:
            return False
        return hmac.compare_digest(
            hashlib.sha256(str(password).encode()).hexdigest(),
            hashlib.sha256(CONFIG.admin_password.encode()).hexdigest())

    def make_admin_token(self, ttl: int = 12 * 3600) -> str:
        exp = str(int(time.time()) + ttl)
        sig = hmac.new(self._admin_secret(), exp.encode(), hashlib.sha256).hexdigest()
        return f"{exp}.{sig}"

    def verify_admin_token(self, token: str) -> bool:
        if not CONFIG.admin_password or not token or "." not in token:
            return False
        exp, sig = token.rsplit(".", 1)
        try:
            if int(exp) < time.time():
                return False
        except ValueError:
            return False
        expected = hmac.new(self._admin_secret(), exp.encode(), hashlib.sha256).hexdigest()
        return hmac.compare_digest(sig, expected)

    def admin_stats(self) -> dict:
        stats = self.cached_stats()
        stats.update({
            **self.cache.stats(),
            **self.rps_status(),
            "scrape_workers": getattr(CONFIG, "scrape_workers", 32),
            **(self.current_scraper.cpu_status()
               if self.current_scraper is not None
               and hasattr(self.current_scraper, "cpu_status")
               else {"cpu_fraction": self._cpu_fraction_for_mode(
                         self.scraper_mode or "backfill"),
                     "cpu_mode": self.scraper_mode or "backfill",
                     "cpu_fraction_backfill": getattr(
                         CONFIG, "scrape_cpu_fraction", 0.7),
                     "cpu_fraction_after_backfill": getattr(
                         CONFIG,
                         "scrape_cpu_fraction_after_backfill", 0.3)}),
            "write_concurrency": getattr(
                self.db, "effective_write_concurrency",
                getattr(CONFIG, "write_concurrency", 4)),
            "write_queue_depth": (
                self.current_scraper.write_queue_depth
                if self.current_scraper is not None else 0),
            "scraping": self.scraping,
            "scraper_mode": self.scraper_mode,
            "scraper_started_at": self.scraper_started_at,
            "scrape_interval_minutes": CONFIG.scrape_interval_minutes,
            "admin_enabled": bool(CONFIG.admin_password),
            "lifecycle": {**self.lifecycle,
                          "progress": self._lifecycle_progress(stats)},
            "reindex_interval_minutes": getattr(
                CONFIG, "reindex_interval_minutes", 30),
            "db_buffer": self.db.buffer_stats(),
            # Posts indexed across ALL Turso accounts (background
            # refresh every 15s): total + per-account rows + stale.
            "posts_count": (self.db.posts_count_status(
                                refresh_if_missing=True)
                            if hasattr(self.db, "posts_count_status")
                            else {"total": stats.get("posts", 0),
                                  "per_account": [], "stale": False,
                                  "updated_at": "", "error": "",
                                  "refresh_seconds": 15}),
            # Turso rollover: active/total account + switch reason
            # (admin only; never URLs/tokens).
            "turso_rollover": (self.db.rollover_stats()
                               if hasattr(self.db, "rollover_stats")
                               else {"enabled": False,
                                     "active_account": 0,
                                     "total_accounts": 0,
                                     "switch_reason": "",
                                     "switched_at": ""}),
        })
        try:
            runs, state = self.db.query_many([
                ("SELECT * FROM scrape_runs ORDER BY id DESC LIMIT 10", []),
                ("SELECT key, value FROM scrape_state "
                 "WHERE key NOT LIKE 'topic_page:%' LIMIT 50", []),
            ])
            stats["recent_runs"] = runs
            stats["state"] = {r["key"]: r["value"] for r in state}
            # Buffered checkpoints overlay persisted state.
            stats["state"].update(self.db.buffered_states())
        except Exception:
            stats["recent_runs"] = []
            stats["state"] = {}
        return stats


def layout(title: str, content: str) -> bytes:
    page = f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{esc(title)} · Scratch Forum Index</title><style>{CSS}</style></head>
<body><header><a class="logo" href="/">Scratch Forum Index</a>
<nav><a href="/">Latest</a><a href="/categories">Categories</a>
<a href="/topics">Topics</a><a href="/stats">Stats</a></nav></header>
<main>{content}</main>
<footer>Unofficial index of public Scratch forum posts ·
<a href="https://scratch.mit.edu/discuss/">scratch.mit.edu/discuss</a></footer>
</body></html>"""
    return page.encode()


def post_body_html(post: dict, q: str = "") -> str:
    """Rendered BBCode when stored; plain text fallback for old posts.
    Search keeps the highlighted plain excerpt (marking inside rendered
    HTML could corrupt tags/attributes)."""
    bbcode = post.get("body_bbcode") or ""
    if bbcode and not q:
        return bbcode_to_html(bbcode)
    return highlight(excerpt(post.get("body_text") or ""), q)


def post_card(post: dict, q: str = "") -> str:
    topic_id = post.get("topic_id") or 0
    title = post.get("topic_title") or f"Topic {topic_id}"
    return f"""<article class="card">
<div class="meta"><span class="badge">{esc(post.get('category_name') or 'Forum')}</span>
<a href="/topic/{topic_id}">{esc(title)}</a></div>
<div class="meta">by <a href="/search?author={quote(str(post.get('author') or ''))}">{esc(post.get('author'))}</a>
· {esc(post.get('created_at'))} ·
<a href="https://scratch.mit.edu/discuss/post/{post.get('id')}/">original post ↗</a></div>
<div class="body">{post_body_html(post, q)}</div>
</article>"""


def search_form(q: str = "", author: str = "", categories=None, category_id: int = 0) -> str:
    options = '<option value="0">All categories</option>'
    for cat in categories or []:
        selected = " selected" if int(cat["id"]) == category_id else ""
        options += f'<option value="{cat["id"]}"{selected}>{esc(cat["name"])}</option>'
    return f"""<form class="search" action="/search" method="get">
<input type="search" name="q" value="{esc(q)}" placeholder="Search posts and topic titles…">
<input type="text" name="author" value="{esc(author)}" placeholder="Author (exact)">
<select name="category">{options}</select>
<button type="submit">Search</button></form>"""


def make_handler(app: App):
    class Handler(BaseHTTPRequestHandler):
        server_version = "ScratchForumIndex/1.0"

        def log_message(self, fmt, *args):  # keep logs quiet
            pass

        def handle(self):
            # Disconnect while reading the request line/headers is
            # routine; don't let socketserver print a traceback.
            try:
                super().handle()
            except CLIENT_DISCONNECT_ERRORS:
                self.close_connection = True

        def handle_one_request(self):
            self._response_started = False  # per request (keep-alive reuses us)
            super().handle_one_request()

        def finish(self):
            # Final flush/close can still hit an aborted socket
            # (WinError 10053) even when the response send was caught.
            try:
                super().finish()
            except CLIENT_DISCONNECT_ERRORS:
                self.close_connection = True

        def _log_server_error(self, method: str, path: str, exc: Exception):
            # Root cause of a 500, exactly once, one line, no traceback.
            # Path only (no query string) so tokens never reach the log.
            detail = " ".join(str(exc).split())
            print(f"[web] {method} {path} failed: "
                  f"{type(exc).__name__}: {detail}", flush=True)

        def _send_server_error(self, method: str, path: str, exc: Exception):
            self._log_server_error(method, path, exc)
            if getattr(self, "_response_started", False):
                # Headers/body already partly sent; a second 500
                # response would corrupt the stream. Just close.
                self.close_connection = True
                return
            # send_bytes swallows client disconnects, so a client that
            # already left cannot turn this into a second traceback.
            self.send_json({"error": str(exc)}, status=500)

        # -- helpers -----------------------------------------------------
        def send_bytes(self, body: bytes, content_type="text/html; charset=utf-8",
                       status=200, cache_control: str = "") -> bool:
            """Send a response; False if the client had already gone."""
            # gzip text/JSON/JS/CSS: the 783KB JS bundle drops to ~230KB.
            if (len(body) > 1024
                    and "gzip" in self.headers.get("Accept-Encoding", "")
                    and any(t in content_type for t in
                            ("text/", "json", "javascript", "svg"))):
                body = gzip.compress(body, compresslevel=1)  # 0.1 CPU: level 6 starved site
                encoding = "gzip"
            else:
                encoding = ""
            try:
                self._response_started = True
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                if encoding:
                    self.send_header("Content-Encoding", encoding)
                    self.send_header("Vary", "Accept-Encoding")
                if cache_control:
                    self.send_header("Cache-Control", cache_control)
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                self.wfile.write(body)
                self.wfile.flush()
            except CLIENT_DISCONNECT_ERRORS:
                self.close_connection = True
                return False
            return True

        def send_json(self, payload, status=200) -> bool:
            return self.send_bytes(json.dumps(payload).encode(),
                                   "application/json", status)

        def param(self, query: dict, name: str, default: str = "") -> str:
            values = query.get(name) or [default]
            return values[0].strip()

        def is_admin(self) -> bool:
            auth = self.headers.get("Authorization", "")
            token = auth[7:] if auth.startswith("Bearer ") else self.headers.get("X-Admin-Token", "")
            return app.verify_admin_token(token.strip())

        def read_json(self) -> dict:
            try:
                length = int(self.headers.get("Content-Length") or 0)
                if length <= 0 or length > 65536:
                    return {}
                return json.loads(self.rfile.read(length).decode() or "{}")
            except Exception:
                return {}

        def int_param(self, query: dict, name: str, default: int) -> int:
            try:
                return int(self.param(query, name, str(default)))
            except ValueError:
                return default

        # -- routes --------------------------------------------------------
        def do_GET(self):
            # PRIORITY fast path first: no urlparse/DB/locks/gzip.
            raw = self.path.split("?", 1)[0].rstrip("/") or "/"
            if raw in ("/api/posts-count", "/api/posts",
                       "/api/posts-per-second", "/health"):
                snap = (app.priority_snapshot()
                        if hasattr(app, "priority_snapshot")
                        else (b"0", b"0", b'{"ok": true}'))
                count_b, pps_b = snap[0], snap[1]
                health_b = snap[2] if len(snap) > 2 else b'{"ok": true}'
                body = (health_b if raw == "/health" else
                        pps_b if raw.endswith("per-second") else count_b)
                try:
                    self._response_started = True
                    self.send_response(200)
                    self.send_header(
                        "Content-Type",
                        "application/json" if raw == "/health"
                        else "text/plain; charset=utf-8")
                    self.send_header("Content-Length", str(len(body)))
                    self.send_header("Cache-Control", "no-store")
                    self.send_header("Access-Control-Allow-Origin", "*")
                    self.end_headers()
                    self.wfile.write(body)
                except CLIENT_DISCONNECT_ERRORS:
                    self.close_connection = True
                return
            slots = getattr(app, "_web_slots", None)
            if slots is not None and not slots.acquire(timeout=5):
                return self.send_json(
                    {"error": "busy"}, status=503)
            try:
                return self._do_GET_inner()
            finally:
                if slots is not None:
                    slots.release()

        def _do_GET_inner(self):
            parsed = urlparse(self.path)
            path, query = parsed.path.rstrip("/") or "/", parse_qs(parsed.query)
            try:
                if path == "/health":
                    buffer = app.db.buffer_stats()
                    return self.send_json({
                        "ok": True, **app.cache.stats(),
                        "backend": app.db.backend,
                        "buffered_total": buffer["buffered_total"],
                        "last_flush_at": buffer["last_flush_at"]})
                if path == "/api/admin/stats":
                    if not self.is_admin():
                        return self.send_json({"error": "unauthorised"}, status=401)
                    return self.send_json(app.admin_stats())
                if path in ("/api/posts-count", "/api/posts"):
                    # Plain-text live count for phone notifications /
                    # widgets: just the number. Live total = DB
                    # count (all accounts, refreshed every 15s) +
                    # buffered posts not yet flushed/in DB, so it
                    # moves during the 10-minute flush interval.
                    total = 0
                    if hasattr(app.db, "posts_count_status"):
                        total = app.db.posts_count_status(
                            ).get("total") or 0
                    return self.send_bytes(
                        str(int(total)).encode(),
                        "text/plain; charset=utf-8")
                if path == "/api/posts-per-second":
                    # Plain-text indexed posts/sec for phone
                    # notifications / widgets: just the number,
                    # live-total delta + recent new-post activity
                    # (+ measured req/s x posts/page fallback), so
                    # it is never 0 while scraping.
                    rate = app.posts_per_second()
                    text = f"{rate or 0.0:.2f}".rstrip("0").rstrip(".")
                    return self.send_bytes(
                        (text or "0").encode(),
                        "text/plain; charset=utf-8")
                if path == "/api/stats":
                    stats = app.cached_stats()
                    stats["lifecycle"] = {
                        k: app.lifecycle.get(k) for k in
                        ("running", "phase", "next_run_at", "cycles")}
                    stats.update(app.cache.stats())
                    stats.update(app.rps_status())
                    stats["db_buffer"] = app.db.buffer_stats()
                    return self.send_json(stats)
                if path == "/api/categories":
                    return self.send_json({"categories": app.cached_categories(), "source": "cache_or_db"})
                if path == "/api/latest":
                    limit = min(200, max(1, self.int_param(query, "limit", 50)))
                    offset = max(0, self.int_param(query, "offset", 0))
                    posts = (app.cache.latest(limit) if offset == 0 else []) or \
                        app.db.latest_posts(limit, offset)
                    return self.send_json({"posts": posts, "source": "cache" if offset == 0 else "db"})
                if path == "/api/search":
                    q = self.param(query, "q")
                    author = self.param(query, "author")
                    category_id = self.int_param(query, "category", 0)
                    limit = min(200, max(1, self.int_param(query, "limit", 50)))
                    offset = max(0, self.int_param(query, "offset", 0))
                    posts = app.search_posts(q, author, category_id,
                                             limit, offset)
                    try:
                        topics = app.db.search_topics(q, 20) if q and offset == 0 else []
                    except Exception:
                        topics = []
                    return self.send_json({"posts": posts, "topics": topics, "query": q})
                if path == "/api/trending":
                    limit = min(50, max(1, self.int_param(query, "limit", 15)))
                    return self.send_json(
                        {"topics": app.db.trending_topics(limit)})
                if path == "/api/topics":
                    q = self.param(query, "q")
                    limit = min(200, max(1, self.int_param(query, "limit", 50)))
                    offset = max(0, self.int_param(query, "offset", 0))
                    return self.send_json({"topics": app.db.search_topics(q, limit, offset), "query": q})
                m = re.fullmatch(r"/api/topic/(\d+)", path)
                if m:
                    tid = int(m.group(1))
                    topic = app.db.topic(tid)
                    limit = min(200, max(1, self.int_param(query, "limit", 100)))
                    offset = max(0, self.int_param(query, "offset", 0))
                    posts = app.db.posts_in_topic(tid, limit, offset)
                    if not topic and not posts:
                        return self.send_json({"error": "Topic not indexed yet — it will appear once the scraper reaches it. This site only serves its cache/database, never live Scratch data.",
                            "id": tid, "indexed": False}, status=404)
                    return self.send_json({"topic": topic, "posts": posts,
                        "total_posts": app.db.count_posts_in_topic(tid)})
                m = re.fullmatch(r"/api/post/(\d+)", path)
                if m:
                    pid = int(m.group(1))
                    post = app.cache.get_post(pid) or app.db.post(pid)
                    if not post:
                        return self.send_json({"error": "Post not indexed yet — it will appear once the scraper reaches it. This site only serves its cache/database, never live Scratch data.",
                            "id": pid, "indexed": False}, status=404)
                    return self.send_json({"post": post, "source": "cache_or_db"})
                m = re.fullmatch(r"/api/category/(\d+)", path)
                if m:
                    cid = int(m.group(1)); cat = app.db.category(cid)
                    if not cat:
                        return self.send_json({"error": "Category not indexed yet — it will appear once the scraper reaches it. This site only serves its cache/database, never live Scratch data.",
                            "id": cid, "indexed": False}, status=404)
                    limit = min(200, max(1, self.int_param(query, "limit", 50)))
                    offset = max(0, self.int_param(query, "offset", 0))
                    return self.send_json({"category": cat,
                        "topics": app.db.topics_in_category(cid, limit, offset),
                        "total_topics": app.db.count_topics_in_category(cid)})
                if path.startswith("/assets/") or path in ("/favicon.svg",):
                    if self.serve_frontend(path):
                        return
                    return self.send_json({"error": "not found"}, status=404)
                if path == "/classic":
                    return self.home()
                if path == "/":
                    if self.serve_frontend(path):
                        return
                    return self.home()
                if path in ("/search", "/topics", "/categories", "/stats", "/admin") or \
                        re.fullmatch(r"/(category|topic|post)/\d+", path):
                    if self.serve_frontend(path):
                        return
                if path == "/search":
                    return self.search(query)
                if path == "/topics":
                    return self.topics(query)
                if path == "/categories":
                    return self.categories_page()
                if path == "/stats":
                    return self.stats_page()
                m = re.fullmatch(r"/category/(\d+)", path)
                if m:
                    return self.category_page(int(m.group(1)), query)
                m = re.fullmatch(r"/topic/(\d+)", path)
                if m:
                    return self.topic_page(int(m.group(1)), query)
                m = re.fullmatch(r"/post/(\d+)", path)
                if m:
                    return self.post_page(int(m.group(1)))
                if not path.startswith("/api/") and self.serve_frontend(path):
                    return
                return self.send_bytes(layout("Not found", "<h1>Not found</h1>"),
                                       status=404)
            except CLIENT_DISCONNECT_ERRORS:
                self.close_connection = True
            except Exception as exc:
                return self._send_server_error("GET", path, exc)

        def do_OPTIONS(self):
            try:
                self._response_started = True
                self.send_response(204)
                self.send_header("Access-Control-Allow-Origin", "*")
                self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
                self.send_header("Access-Control-Allow-Headers", "Content-Type, X-Scrape-Token, Authorization, X-Admin-Token")
                self.end_headers()
            except CLIENT_DISCONNECT_ERRORS:
                self.close_connection = True

        def serve_frontend(self, path):
            dist = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                "frontend", "dist")
            index = os.path.join(dist, "index.html")
            if not os.path.isfile(index):
                return False
            rel = path.lstrip("/")
            candidate = os.path.normpath(os.path.join(dist, rel)) if rel else index
            if rel and candidate.startswith(dist) and os.path.isfile(candidate):
                ctype = mimetypes.guess_type(candidate)[0] or "application/octet-stream"
                with open(candidate, "rb") as fh:
                    self.send_bytes(
                        fh.read(), ctype,
                        cache_control="public, max-age=31536000, immutable"
                        if "/assets/" in path else "public, max-age=3600")
                return True
            if "." in os.path.basename(path):  # missing asset
                return False
            with open(index, "rb") as fh:
                self.send_bytes(fh.read(), cache_control="no-cache")
            return True

        def do_POST(self):
            path = urlparse(self.path).path.rstrip("/")
            try:
                return self._do_post()
            except CLIENT_DISCONNECT_ERRORS:
                self.close_connection = True
            except Exception as exc:
                return self._send_server_error("POST", path, exc)

        def _do_post(self):
            parsed = urlparse(self.path)
            path = parsed.path.rstrip("/")
            if path == "/api/admin/login":
                now = time.time()
                app._login_attempts = [t for t in app._login_attempts if now - t < 300]
                if len(app._login_attempts) >= 10:
                    return self.send_json({"error": "too many attempts, wait 5 minutes"}, status=429)
                body = self.read_json()
                if not CONFIG.admin_password:
                    return self.send_json({"error": "admin disabled: set ADMIN_PASSWORD env var"}, status=503)
                if not app.check_admin_password(str(body.get("password", ""))):
                    app._login_attempts.append(now)
                    return self.send_json({"error": "wrong password"}, status=401)
                return self.send_json({"token": app.make_admin_token(), "expires_in": 12 * 3600})
            if path.startswith("/api/admin/"):
                if not self.is_admin():
                    return self.send_json({"error": "unauthorised"}, status=401)
                body = self.read_json()
                if path == "/api/admin/config":
                    try:
                        rps = float(body.get("rps"))
                    except (TypeError, ValueError):
                        return self.send_json({"error": "rps must be a number"}, status=400)
                    return self.send_json(app.set_rps(rps))
                if path == "/api/admin/scraper":
                    action = str(body.get("action", ""))
                    if action in ("start_latest", "start_backfill",
                                  "start_sample", "start_reindex",
                                  "start_lifecycle"):
                        started = app.trigger_scrape(action.replace("start_", ""))
                        return self.send_json(
                            {"started": started, "mode": app.scraper_mode,
                             "lifecycle": dict(app.lifecycle)},
                            status=202 if started else 409)
                    if action == "stop_lifecycle":
                        return self.send_json(
                            {"stopped": app.stop_lifecycle(),
                             "lifecycle": dict(app.lifecycle)})
                    if action == "pause":
                        paused = app.pause_scrape()
                        return self.send_json(
                            {"paused": paused,
                             "db_buffer": app.db.buffer_stats()})
                    return self.send_json({"error": "unknown action"}, status=400)
                if path == "/api/admin/flush":
                    try:
                        return self.send_json(
                            {"flushed": True,
                             "flush_queued": True,
                             "db_buffer": app.flush_buffer_async("admin")})
                    except Exception as exc:
                        return self.send_json(
                            {"flushed": False, "error": str(exc),
                             "db_buffer": app.db.buffer_stats()},
                            status=502)
                if path == "/api/admin/recount":
                    # Manual only: real COUNT(*) across accounts.
                    # Zero cost when unused; never periodic (it
                    # burns Turso rows-read quota).
                    try:
                        return self.send_json(
                            {"posts_count":
                             app.db.refresh_posts_count()})
                    except Exception as exc:
                        return self.send_json(
                            {"error": str(exc)}, status=502)
                if path == "/api/admin/cache/refresh":
                    return self.send_json({"cached_posts": app.refresh_cache()})
                return self.send_json({"error": "not found"}, status=404)
            if path == "/admin/scrape":
                token = self.headers.get("X-Scrape-Token", "")
                if not CONFIG.scrape_token or token != CONFIG.scrape_token:
                    return self.send_json({"error": "unauthorised"}, status=401)
                started = app.trigger_scrape()
                return self.send_json({"started": started},
                                      status=202 if started else 409)
            return self.send_json({"error": "not found"}, status=404)

        # -- pages ---------------------------------------------------------
        def home(self):
            stats = app.cached_stats()
            posts = app.cache.latest(30) or app.db.latest_posts(30)
            cards = "".join(post_card(p) for p in posts) or \
                '<div class="card">No posts indexed yet. Run the scraper: ' \
                '<code>python3 scraper.py sample</code></div>'
            content = f"""<h1>Latest forum posts</h1>
{search_form(categories=app.cached_categories())}
<div class="grid">
<div class="stat"><b>{stats['posts']:,}</b>posts indexed</div>
<div class="stat"><b>{stats['topics']:,}</b>topics</div>
<div class="stat"><b>{stats['categories']:,}</b>categories</div>
<div class="stat"><b>{len(app.cache):,}</b>in latest-posts cache</div>
</div><p></p>{cards}"""
            self.send_bytes(layout("Latest", content))

        def search(self, query):
            q = self.param(query, "q")
            author = self.param(query, "author")
            category_id = self.int_param(query, "category", 0)
            posts = app.search_posts(q, author, category_id, 50)
            topics = app.db.search_topics(q, 20) if q else []
            topic_cards = "".join(
                f'<div class="card"><span class="badge">{esc(t.get("category_name"))}</span>'
                f'<a class="title" href="/topic/{t["id"]}">{highlight(t.get("title") or "", q)}</a>'
                f'<div class="meta">by {esc(t.get("author"))} · {t.get("replies", 0)} replies · '
                f'last post {esc(t.get("last_post_at"))}</div></div>'
                for t in topics)
            cards = "".join(post_card(p, q) for p in posts) or \
                '<div class="card">No matching posts in the index yet.</div>'
            content = f"""<h1>Search</h1>
{search_form(q, author, app.cached_categories(), category_id)}
{'<h2>Topics</h2>' + topic_cards if topic_cards else ''}
<h2>Posts</h2>{cards}"""
            self.send_bytes(layout("Search", content))

        def topics(self, query):
            q = self.param(query, "q")
            rows = app.db.search_topics(q, 100)
            cards = "".join(
                f'<div class="card"><span class="badge">{esc(t.get("category_name"))}</span>'
                f'<a class="title" href="/topic/{t["id"]}">{highlight(t.get("title") or "", q)}</a>'
                f'<div class="meta">by {esc(t.get("author"))} · {t.get("replies", 0)} replies · '
                f'{t.get("views", 0)} views · last post {esc(t.get("last_post_at"))} '
                f'by {esc(t.get("last_post_by"))}</div></div>'
                for t in rows) or '<div class="card">No topics indexed yet.</div>'
            content = f"""<h1>Topics</h1>
<form class="search" action="/topics" method="get">
<input type="search" name="q" value="{esc(q)}" placeholder="Search topic titles or authors…">
<button type="submit">Search</button></form>{cards}"""
            self.send_bytes(layout("Topics", content))

        def categories_page(self):
            rows = app.cached_categories()
            groups: dict[str, list] = {}
            for cat in rows:
                groups.setdefault(cat.get("group_name") or "Forums", []).append(cat)
            sections = ""
            for group, cats in groups.items():
                cards = "".join(
                    f'<div class="card"><a class="title" href="/category/{c["id"]}">'
                    f'{esc(c["name"])}</a><div class="meta">{esc(c.get("description"))}</div>'
                    f'<div class="meta">{int(c.get("topic_count") or 0):,} topics · '
                    f'{int(c.get("post_count") or 0):,} posts on Scratch · '
                    f'last post {esc(c.get("last_post_at"))}</div></div>'
                    for c in cats)
                sections += f"<h2>{esc(group)}</h2>{cards}"
            self.send_bytes(layout(
                "Categories",
                f"<h1>Categories</h1>{sections or '<div class=card>No categories yet.</div>'}"))

        def category_page(self, category_id: int, query):
            cat = app.db.category(category_id)
            if not cat:
                return self.send_bytes(layout("Not found", "<h1>Category not indexed</h1>"),
                                       status=404)
            page = max(1, self.int_param(query, "page", 1))
            topics = app.db.topics_in_category(category_id, 50, (page - 1) * 50)
            cards = "".join(
                f'<div class="card">{"<span class=badge>Sticky</span>" if t.get("sticky") else ""}'
                f'<a class="title" href="/topic/{t["id"]}">{esc(t.get("title"))}</a>'
                f'<div class="meta">by {esc(t.get("author"))} · {t.get("replies", 0)} replies · '
                f'last post {esc(t.get("last_post_at"))} by {esc(t.get("last_post_by"))}</div></div>'
                for t in topics) or '<div class="card">No topics indexed in this category yet.</div>'
            pager = ""
            if page > 1:
                pager += f'<a href="/category/{category_id}?page={page - 1}">← Newer</a> '
            if len(topics) == 50:
                pager += f'<a href="/category/{category_id}?page={page + 1}">Older →</a>'
            content = f"""<h1>{esc(cat['name'])}</h1>
<p class="meta">{esc(cat.get('description'))} ·
<a href="https://scratch.mit.edu/discuss/{category_id}/">open on Scratch ↗</a></p>
{cards}<p>{pager}</p>"""
            self.send_bytes(layout(cat["name"], content))

        def topic_page(self, topic_id: int, query):
            topic = app.db.topic(topic_id)
            page = max(1, self.int_param(query, "page", 1))
            posts = app.db.posts_in_topic(topic_id, 100, (page - 1) * 100)
            title = (topic or {}).get("title") or f"Topic {topic_id}"
            cards = "".join(
                f'<article class="card"><div class="meta">#{p.get("position") or "?"} '
                f'by <a href="/search?author={quote(str(p.get("author") or ""))}">{esc(p.get("author"))}</a>'
                f' · {esc(p.get("created_at"))} · '
                f'<a href="https://scratch.mit.edu/discuss/post/{p["id"]}/">original ↗</a></div>'
                f'<div class="body">{post_body_html(p)}</div></article>'
                for p in posts) or \
                '<div class="card">No posts from this topic indexed yet.</div>'
            pager = ""
            if page > 1:
                pager += f'<a href="/topic/{topic_id}?page={page - 1}">← Previous</a> '
            if len(posts) == 100:
                pager += f'<a href="/topic/{topic_id}?page={page + 1}">Next →</a>'
            content = f"""<h1>{esc(title)}</h1>
<p class="meta">{esc((topic or {}).get('category_name') or '')} ·
<a href="https://scratch.mit.edu/discuss/topic/{topic_id}/">open on Scratch ↗</a></p>
{cards}<p>{pager}</p>"""
            self.send_bytes(layout(title, content))

        def post_page(self, post_id: int):
            # Cache/DB only — never redirect to or fetch live Scratch.
            post = app.cache.get_post(post_id) or app.db.post(post_id)
            if not post:
                return self.send_bytes(layout(
                    "Not indexed yet",
                    "<h1>Post not indexed yet</h1><div class='card'>"
                    "It will appear here once the scraper reaches it. "
                    "This site only serves its cache/database.</div>"),
                    status=404)
            self.send_bytes(layout(f"Post {post_id}",
                                   f"<h1>Post #{post_id}</h1>{post_card(post)}"))

        def stats_page(self):
            stats = app.cached_stats()
            last = stats.get("last_run") or {}
            content = f"""<h1>Index stats</h1><div class="grid">
<div class="stat"><b>{stats['posts']:,}</b>posts indexed</div>
<div class="stat"><b>{stats['topics']:,}</b>topics</div>
<div class="stat"><b>{stats['categories']:,}</b>categories</div>
<div class="stat"><b>{stats['authors']:,}</b>authors seen</div>
<div class="stat"><b>{len(app.cache):,}</b>posts in cache (no count cap)</div>
<div class="stat"><b>{app.cache.approx_bytes() / 1_000_000:.1f} / {app.cache.budget_mb:.0f} MB</b>cache memory budget</div>
</div>
<div class="card"><div class="meta">Database backend</div>{esc(stats['backend'])}
<div class="meta">Newest indexed post</div>{esc(stats['newest_post_at'] or '—')}
<div class="meta">Oldest indexed post</div>{esc(stats['oldest_post_at'] or '—')}
<div class="meta">Last scrape run</div>
{esc(last.get('mode') or 'never')} · finished {esc(last.get('finished_at') or '—')} ·
{last.get('pages', 0)} pages · {last.get('posts', 0)} posts · {last.get('errors', 0)} errors
<div class="meta">Cache refreshed</div>{esc(app.cache.refreshed_at or '—')}</div>"""
            self.send_bytes(layout("Stats", content))

    return Handler


class _Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128  # absorb poll bursts, no refused conns
    allow_reuse_address = True


def serve(app: App, host: str, port: int) -> ThreadingHTTPServer:
    import sys
    sys.setswitchinterval(0.001)  # web threads preempt scraper sooner
    if hasattr(app, "start_priority_snapshot"):
        app.start_priority_snapshot()
    return _Server((host, port), make_handler(app))
