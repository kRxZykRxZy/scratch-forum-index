"""Polite, resumable, parallel Scratch forum scraper.

Flow: categories -> topics (latest activity first) -> posts.
Modes:
  latest    Refresh categories + first topic page of each category and
            the newest posts of recently-active topics. Cheap; run often.
  backfill  Walk every category/topic page, checkpointing cursors in
            scrape_state so it can stop/resume any time. Dedupe is by
            primary-key upsert, so re-scraping is harmless.
  sample    Tiny polite run for testing (limits everywhere).

Speed design (Turso concurrent writes):
  * SCRAPE_WORKERS fetch threads (default 8) overlap network latency,
    HTML parsing and write latency. They share ONE RateLimiter, so the
    total request rate to Scratch never exceeds SCRAPE_RPS (default 10,
    admin max 50; default 10) no matter how many workers run. Retries also consume
    rate slots, and a 429 pauses every worker for Retry-After.
  * Parsed pages go through a bounded write queue
    (SCRAPE_QUEUE_SIZE, default 32) to WRITE_CONCURRENCY writer
    threads (default 4). When the queue is full, fetch workers block
    instead of piling parsed pages into RAM (backpressure), so memory
    stays bounded on Render free (512 MB): at most ~2x workers pages
    in flight + queue-size pages waiting to write.
  * Writers hand parsed pages to the Database write buffer, which
    dedupes by ID and flushes to Turso/SQLite in one batch every
    DB_FLUSH_SECONDS (default 60; early on RAM caps, pause, shutdown,
    admin request, or run end). The latest-posts cache updates the
    moment a page is scraped, so the UI never waits for a flush.
    Flushes issue multi-row upserts as concurrent libSQL pipelines;
    db.Database caps in-flight Turso pipelines at WRITE_CONCURRENCY
    globally. Local SQLite is single-writer, so writers collapse to
    1 there.
  * Bulk reads (topic cursors, topics-with-posts) replace per-topic
    queries. Checkpoints only advance after the write they cover has
    succeeded; topic cursors track the contiguous completed page
    prefix, so out-of-order parallel completion cannot skip pages.
"""
from __future__ import annotations

import concurrent.futures
import contextlib
import gzip
import io
import json
import math
import queue
import random
import threading
import time
import http.client
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field

from . import parser
from .config import CONFIG
from .db import Database, utcnow

BASE = "https://scratch.mit.edu"
POSTS_PER_PAGE = 20  # Scratch forum pagination


def _clamp_rps(rps: float) -> float:
    return max(0.2, min(float(rps), 50.0))


class RateLimiter:
    """Shared token-bucket limiter: total rate across all workers.

    Capacity is one token (no bursts). Workers block on a condition,
    so set_rps() from the admin panel wakes them immediately and the
    new rate applies to the very next request — speeding up from
    0.2 to 10 req/s does not wait out previously reserved slots.
    Grant timestamps are kept for a measured req/s readout.
    """

    def __init__(self, rps: float):
        self._cond = threading.Condition()
        self.rps = _clamp_rps(rps)
        self.interval = 1.0 / self.rps
        self._tokens = 1.0
        self._last_refill = time.monotonic()
        self._paused_until = 0.0
        self._grants: list[float] = []  # monotonic grant times, last 60s
        self.total_grants = 0

    def _refill(self, now: float) -> None:
        elapsed = now - self._last_refill
        if elapsed > 0:
            self._tokens = min(1.0, self._tokens + elapsed * self.rps)
            self._last_refill = now

    def set_rps(self, rps: float) -> float:
        with self._cond:
            self._refill(time.monotonic())  # settle at the old rate first
            self.rps = _clamp_rps(rps)
            self.interval = 1.0 / self.rps
            self._cond.notify_all()  # wake workers to re-time their wait
            return self.rps

    def pause(self, seconds: float) -> None:
        """Global pause (429 Retry-After): every worker waits."""
        with self._cond:
            self._paused_until = max(
                self._paused_until, time.monotonic() + max(0.0, seconds))
            self._cond.notify_all()

    def wait(self) -> None:
        with self._cond:
            while True:
                now = time.monotonic()
                self._refill(now)
                if self._tokens >= 1.0 and now >= self._paused_until:
                    self._tokens -= 1.0
                    self.total_grants += 1
                    self._grants.append(now)
                    cutoff = now - 60.0
                    while self._grants and self._grants[0] < cutoff:
                        self._grants.pop(0)
                    return
                wait_for = (1.0 - self._tokens) / self.rps
                if self._paused_until > now:
                    wait_for = max(wait_for, self._paused_until - now)
                self._cond.wait(timeout=max(0.001, wait_for))

    def measured_rps(self, window: float = 10.0) -> float:
        """Actual granted requests/sec over the last `window` seconds.

        While grants are flowing this is (grants-1)/(last-first), which
        reads the true steady rate without the first-token skew; once
        idle it decays as count/window.
        """
        now = time.monotonic()
        with self._cond:
            grants = [t for t in self._grants if t >= now - window]
            if len(grants) >= 2 and now - grants[-1] <= 2 * self.interval:
                span = grants[-1] - grants[0]
                if span > 0:
                    return round((len(grants) - 1) / span, 2)
            return round(len(grants) / window, 2) if grants else 0.0


@dataclass
class ScrapeStats:
    pages: int = 0
    topics: int = 0
    posts: int = 0
    errors: int = 0
    notes: list[str] = field(default_factory=list)
    _lock: threading.Lock = field(default_factory=threading.Lock,
                                   repr=False, compare=False)

    def inc(self, **counts: int) -> None:
        with self._lock:
            for name, amount in counts.items():
                setattr(self, name, getattr(self, name) + amount)


class Fetcher:
    """Thread-safe fetcher; every attempt passes the shared limiter."""

    def __init__(self, rps: float, user_agent: str):
        self.limiter = RateLimiter(rps)
        self.user_agent = user_agent
        self._local = threading.local()  # persistent HTTPS conn/thread

    def _fetch_once(self, url: str) -> str:
        """One GET on a reused connection: no TLS handshake per page
        (that dominated fetch latency and CPU on Render free)."""
        parts = urllib.parse.urlsplit(url)
        conn = getattr(self._local, "conn", None)
        if conn is None or getattr(self._local, "host", None) != parts.netloc:
            if conn is not None:
                conn.close()
            conn = http.client.HTTPSConnection(parts.netloc, timeout=20)
            self._local.conn, self._local.host = conn, parts.netloc
        path = parts.path + ("?" + parts.query if parts.query else "")
        try:
            conn.request("GET", path, headers={
                "User-Agent": self.user_agent, "Accept": "text/html",
                "Accept-Encoding": "gzip", "Connection": "keep-alive"})
            resp = conn.getresponse()
            raw = resp.read()
        except BaseException:
            self._local.conn = None
            try:
                conn.close()
            except Exception:
                pass
            raise
        if resp.status >= 400:
            raise urllib.error.HTTPError(url, resp.status, resp.reason,
                                         resp.headers, None)
        if resp.getheader("Content-Encoding") == "gzip":
            raw = gzip.GzipFile(fileobj=io.BytesIO(raw)).read()
        return raw.decode("utf-8", errors="replace")

    def get(self, path: str, retries: int = 3) -> str:
        url = path if path.startswith("http") else BASE + path
        last_error: Exception | None = None
        for attempt in range(retries + 1):
            self.limiter.wait()
            try:
                return self._fetch_once(url)
            except urllib.error.HTTPError as exc:
                last_error = exc
                if exc.code == 404:
                    raise
                if exc.code not in (429, 500, 502, 503, 504) \
                        or attempt == retries:
                    raise
                retry_after = exc.headers.get("Retry-After") \
                    if exc.headers else None
                delay = float(retry_after) \
                    if (retry_after or "").isdigit() \
                    else min(60, 2 ** attempt * 2)
                delay += random.uniform(0, 1)
                if exc.code == 429:
                    # Scratch asked everyone to slow down, not just us.
                    self.limiter.pause(delay)
                else:
                    time.sleep(delay)
            except (urllib.error.URLError, TimeoutError, OSError,
                    http.client.HTTPException) as exc:  # incl. IncompleteRead
                last_error = exc
                if attempt == retries:
                    raise
                time.sleep(0.2 * (attempt + 1))  # transient: do not stall workers
        raise RuntimeError(f"fetch failed {url}: {last_error}")


class WritePipeline:
    """Bounded queue + writer threads issuing concurrent DB writes.

    submit() blocks when the queue is full: that is the backpressure
    that keeps parsed pages from accumulating in RAM when Turso is
    slower than the fetchers. Each job returns a Future so callers can
    checkpoint only after the write succeeds.
    """

    _STOP = object()

    def __init__(self, writers: int, queue_size: int):
        self.writers = max(1, writers)
        self.queue: queue.Queue = queue.Queue(maxsize=max(1, queue_size))
        self._threads: list[threading.Thread] = []
        self._started = False

    def start(self) -> None:
        if self._started:
            return
        self._started = True
        for i in range(self.writers):
            thread = threading.Thread(
                target=self._run, name=f"scrape-writer-{i}", daemon=True)
            thread.start()
            self._threads.append(thread)

    def _run(self) -> None:
        while True:
            item = self.queue.get()
            try:
                if item is self._STOP:
                    return
                fn, future = item
                if not future.set_running_or_notify_cancel():
                    continue
                try:
                    future.set_result(fn())
                except BaseException as exc:  # delivered via future
                    future.set_exception(exc)
            finally:
                self.queue.task_done()

    def submit(self, fn) -> concurrent.futures.Future:
        if not self._started:
            self.start()
        future: concurrent.futures.Future = concurrent.futures.Future()
        self.queue.put((fn, future))  # blocks when full = backpressure
        return future

    @property
    def depth(self) -> int:
        return self.queue.qsize()

    def close(self) -> None:
        """Drain queued writes, then stop writer threads."""
        if not self._started:
            return
        self.queue.join()
        for _ in self._threads:
            self.queue.put(self._STOP)
        for thread in self._threads:
            thread.join(timeout=10)
        self._threads = []
        self._started = False


class Scraper:
    def __init__(self, db: Database, cache=None, rps: float | None = None,
                 workers: int | None = None,
                 write_concurrency: int | None = None,
                 queue_size: int | None = None, log=print):
        self.db = db
        self.cache = cache
        self.fetcher = Fetcher(rps if rps is not None else CONFIG.scrape_rps,
                               CONFIG.user_agent)
        self.workers = max(1, min(
            workers if workers is not None
            else getattr(CONFIG, "scrape_workers", 32), 128))
        wanted_writers = max(1, min(
            write_concurrency if write_concurrency is not None
            else getattr(CONFIG, "write_concurrency", 4), 16))
        # SQLite serialises writes anyway; extra writers only contend.
        db_cap = getattr(db, "effective_write_concurrency", wanted_writers)
        self.write_concurrency = max(1, min(wanted_writers, db_cap))
        self.queue_size = max(1, min(
            queue_size if queue_size is not None
            else getattr(CONFIG, "scrape_queue_size", 32), 512))
        self.log = log
        self.stats = ScrapeStats()
        self._stop = threading.Event()
        self._pipeline: WritePipeline | None = None
        self._category_names: dict[int, str] = {}

    def stop(self) -> None:
        self._stop.set()

    @property
    def write_queue_depth(self) -> int:
        return self._pipeline.depth if self._pipeline else 0

    @contextlib.contextmanager
    def _writes(self):
        """Active write pipeline for a run (re-entrant for run_sample)."""
        if self._pipeline is not None:
            yield self._pipeline
            return
        pipeline = WritePipeline(self.write_concurrency, self.queue_size)
        pipeline.start()
        self._pipeline = pipeline
        try:
            yield pipeline
        finally:
            pipeline.close()
            self._pipeline = None

    def _submit_write(self, fn) -> concurrent.futures.Future:
        if self._pipeline is not None:
            return self._pipeline.submit(fn)
        future: concurrent.futures.Future = concurrent.futures.Future()
        try:
            future.set_result(fn())
        except BaseException as exc:
            future.set_exception(exc)
        return future

    # -- bounded parallel map ---------------------------------------------
    def _parallel(self, items, fn):
        """Yield (item, result, error) as fetch tasks complete.

        Items are pulled lazily and at most 2x workers tasks are in
        flight, so generators over huge topic/page ranges stay O(1)
        memory. After stop(), no new tasks start; in-flight ones drain.
        """
        iterator = iter(items)
        # Fetch latency (~0.5-1s/page) is the bottleneck, not the
        # limiter: with 4 workers the ceiling was ~5 req/s however
        # high SCRAPE_RPS was set. Size the pool for the configured
        # rate (2.5 workers per req/s) so measured reaches configured.
        effective_workers = max(1, min(16, max(
            self.workers, math.ceil(self.fetcher.limiter.rps * 1.2) + 2)))
        max_inflight = max(1, effective_workers * 2)
        inflight: dict[concurrent.futures.Future, object] = {}
        exhausted = False
        with concurrent.futures.ThreadPoolExecutor(
                max_workers=effective_workers,
                thread_name_prefix="scrape-fetch") as pool:
            while inflight or not exhausted:
                while not exhausted and not self._stop.is_set() \
                        and len(inflight) < max_inflight:
                    try:
                        item = next(iterator)
                    except StopIteration:
                        exhausted = True
                        break
                    inflight[pool.submit(fn, item)] = item
                if not inflight:
                    break
                done, _ = concurrent.futures.wait(
                    inflight,
                    return_when=concurrent.futures.FIRST_COMPLETED)
                for future in done:
                    item = inflight.pop(future)
                    try:
                        yield item, future.result(), None
                    except BaseException as exc:
                        yield item, None, exc

    def _drain_writes(self, pending: list, on_done=None,
                      wait_all: bool = False) -> None:
        """Collect finished write futures; optionally wait for all.

        pending entries are (future, tag). on_done(tag, error) runs in
        the coordinator thread, so checkpoint bookkeeping needs no lock.
        """
        while pending:
            done = [entry for entry in pending if entry[0].done()]
            if not done:
                if not wait_all:
                    return
                concurrent.futures.wait(
                    [entry[0] for entry in pending],
                    return_when=concurrent.futures.FIRST_COMPLETED)
                continue
            for entry in done:
                pending.remove(entry)
                future, tag = entry
                error = None
                try:
                    future.result()
                except BaseException as exc:
                    error = exc
                if on_done is not None:
                    on_done(tag, error)
            if not wait_all:
                return

    def _bound_pending(self, pending: list, on_done=None) -> None:
        """Backpressure: don't let uncollected write futures pile up."""
        limit = self.queue_size + self.write_concurrency
        while len(pending) >= limit:
            self._drain_writes(pending, on_done=on_done, wait_all=True)

    # -- pieces ----------------------------------------------------------
    def scrape_categories(self) -> list[dict]:
        html = self.fetcher.get("/discuss/")
        self.stats.inc(pages=1)
        categories = parser.parse_categories(html)
        self._category_names = {c["id"]: c.get("name", "")
                                for c in categories}
        self.db.upsert_categories(categories)
        self.log(f"categories: {len(categories)}")
        return categories

    def _fetch_topic_page(self, topic: dict, page: int) -> list[dict]:
        html = self.fetcher.get(f"/discuss/topic/{topic['id']}/?page={page}")
        self.stats.inc(pages=1)
        return parser.parse_posts(
            html, topic["id"], topic.get("category_id", 0),
            page=page, per_page=POSTS_PER_PAGE)

    def _store_posts(self, posts: list[dict], topic: dict) -> None:
        """Buffer one page of posts for the next DB flush, and cache
        them immediately so the UI shows them before the flush."""
        if not posts:
            return
        self.db.upsert_posts(posts)
        self.stats.inc(posts=len(posts))
        if self.cache is not None:
            category_name = self._category_names.get(
                topic.get("category_id", 0), "")
            for post in posts:
                post.setdefault("topic_title", topic.get("title", ""))
                post.setdefault("category_name", category_name)
            self.cache.add(posts)

    def scrape_topic_page(self, topic: dict, page: int) -> list[dict]:
        """Fetch one page of a topic's posts and store them (batch write)."""
        posts = self._fetch_topic_page(topic, page)
        self._store_posts(posts, topic)
        return posts

    @staticmethod
    def _topic_pages(topic: dict) -> int:
        total = int(topic.get("replies", 0)) + 1
        return max(1, math.ceil(total / POSTS_PER_PAGE))

    def scrape_topic_latest(self, topic: dict) -> None:
        """Newest posts of a topic: last page (plus first page if new)."""
        last_page = self._topic_pages(topic)
        pages = [last_page]
        if last_page > 1 and topic["id"] not in \
                self.db.topics_with_posts([topic["id"]]):
            pages.insert(0, 1)  # first page holds the OP
        with self._writes():
            pending = []
            for _item, posts, error in self._parallel(
                    pages, lambda page: self._fetch_topic_page(topic, page)):
                if error is not None:
                    raise error
                pending.append((self._submit_write(
                    lambda posts=posts: self._store_posts(posts, topic)),
                    None))
            self._drain_writes(pending, wait_all=True)

    def _scrape_topics_parallel(self, states: list[dict]) -> None:
        """Fetch+write every outstanding page of the given topics.

        Each state dict: topic, pages, next_cursor (first unwritten
        page), completed (set), failed, terminal_404, persisted.
        next_cursor only advances over the contiguous completed prefix.
        Cursors persist every 10 pages and at the end (bulk write).
        """
        # Freeze start cursors: next_cursor mutates as writes land, and
        # the lazy job generator must not skip/duplicate pages.
        for state in states:
            state["start_cursor"] = state["next_cursor"]

        def jobs():
            # Round-robin by page offset so no single huge topic can
            # monopolise the workers while others wait.
            max_span = max(
                (s["pages"] - s["start_cursor"] + 1 for s in states),
                default=0)
            for offset in range(max_span):
                for state in states:
                    page = state["start_cursor"] + offset
                    if page > state["pages"] or state["failed"] \
                            or state["terminal_404"]:
                        continue
                    yield state, page

        pending: list = []

        def on_write_done(tag, error):
            state, page = tag
            if error is not None:
                state["failed"] = True
                self.stats.inc(errors=1)
                self.log(f"topic {state['topic']['id']} page {page} "
                         f"write error: {error}")
                return
            state["completed"].add(page)
            while state["next_cursor"] in state["completed"]:
                state["completed"].discard(state["next_cursor"])
                state["next_cursor"] += 1
            if state["next_cursor"] - state["persisted"] >= 10:
                state["persisted"] = state["next_cursor"]
                pending.append((self._submit_write(
                    lambda tid=state["topic"]["id"],
                    cursor=state["next_cursor"]:
                    self.db.set_state(f"topic_page:{tid}", str(cursor))),
                    (state, page)))

        for (state, page), posts, error in self._parallel(
                jobs(),
                lambda job: self._fetch_topic_page(job[0]["topic"], job[1])):
            topic = state["topic"]
            if error is not None:
                if isinstance(error, urllib.error.HTTPError) \
                        and error.code == 404:
                    state["terminal_404"] = page
                else:
                    state["failed"] = True
                    self.stats.inc(errors=1)
                    self.log(f"topic {topic['id']} page {page} error: {error}")
                continue
            pending.append((self._submit_write(
                lambda posts=posts, topic=topic:
                self._store_posts(posts, topic)), (state, page)))
            self._drain_writes(pending, on_done=on_write_done)
            self._bound_pending(pending, on_done=on_write_done)
        self._drain_writes(pending, on_done=on_write_done, wait_all=True)

        # Persist every cursor in one bulk batch.
        cursors: dict[str, str] = {}
        for state in states:
            topic_id = state["topic"]["id"]
            if state["next_cursor"] > state["pages"] or (
                    state["terminal_404"]
                    and state["next_cursor"] >= state["terminal_404"]):
                cursors[f"topic_page:{topic_id}"] = "done"
                state["done"] = True
            else:
                cursors[f"topic_page:{topic_id}"] = str(state["next_cursor"])
        if cursors:
            self.db.set_states(cursors)

    def scrape_topic_all(self, topic: dict, resume: bool = True) -> None:
        """All pages of a topic, checkpointing the page cursor."""
        pages = self._topic_pages(topic)
        start = 1
        if resume:
            raw = self.db.get_state(f"topic_page:{topic['id']}", "1")
            if raw == "done":
                return
            try:
                start = max(1, int(raw or 1))
            except ValueError:
                start = 1
        state = {"topic": topic, "pages": pages, "next_cursor": start,
                 "completed": set(), "failed": False,
                 "terminal_404": 0, "persisted": start, "done": False}
        with self._writes():
            self._scrape_topics_parallel([state])

    # -- modes -----------------------------------------------------------
    def run_latest(self, max_topics_per_category: int = 10,
                   category_ids: list[int] | None = None,
                   categories: list[dict] | None = None,
                   record_mode: str = "latest") -> ScrapeStats:
        started = utcnow()
        self.stats = ScrapeStats()
        if categories is None:
            categories = self.scrape_categories()
        else:
            self._category_names = {c["id"]: c.get("name", "")
                                    for c in categories}
        if category_ids:
            categories = [c for c in categories if c["id"] in category_ids]

        with self._writes():
            pending: list = []

            def on_write_done(_tag, error):
                if error is not None:
                    self.stats.inc(errors=1)
                    self.log(f"write error: {error}")

            # Phase 1: topic lists for all categories in parallel.
            fresh: dict[int, dict] = {}

            def fetch_category(category):
                html = self.fetcher.get(f"/discuss/{category['id']}/")
                self.stats.inc(pages=1)
                return parser.parse_topic_list(html, category["id"])

            for category, topics, error in self._parallel(
                    categories, fetch_category):
                if error is not None:
                    self.stats.inc(errors=1)
                    self.log(f"category {category['id']} error: {error}")
                    continue
                # Sticky topics are old; latest-first means non-sticky.
                topics.sort(key=lambda t: bool(t["sticky"]))
                chosen = [t for t in topics
                          if not t["sticky"]][:max_topics_per_category]
                for topic in chosen:
                    fresh.setdefault(topic["id"], topic)  # dedupe
                pending.append((self._submit_write(
                    lambda topics=topics: (
                        self.db.upsert_topics(topics),
                        self.stats.inc(topics=len(topics)))), None))
                self._drain_writes(pending, on_done=on_write_done)
                self._bound_pending(pending, on_done=on_write_done)
                self.log(f"category {category['id']} {category['name']}: "
                         f"{len(topics)} topics, {len(chosen)} refreshed")

            # Phase 2: newest page(s) of every fresh topic in parallel.
            # One bulk query decides which topics also need page 1 (OP).
            need_first = [t for t in fresh.values()
                          if self._topic_pages(t) > 1]
            have_posts = self.db.topics_with_posts(
                [t["id"] for t in need_first]) if need_first else set()
            jobs: list[tuple[dict, int]] = []
            seen: set[tuple[int, int]] = set()
            for topic in fresh.values():
                last_page = self._topic_pages(topic)
                pages = [last_page]
                if last_page > 1 and topic["id"] not in have_posts:
                    pages.insert(0, 1)
                for page in pages:
                    key = (topic["id"], page)
                    if key not in seen:
                        seen.add(key)
                        jobs.append((topic, page))

            for (topic, page), posts, error in self._parallel(
                    jobs, lambda job: self._fetch_topic_page(job[0], job[1])):
                if error is not None:
                    self.stats.inc(errors=1)
                    self.log(f"topic {topic['id']} error: {error}")
                    continue
                pending.append((self._submit_write(
                    lambda posts=posts, topic=topic:
                    self._store_posts(posts, topic)), None))
                self._drain_writes(pending, on_done=on_write_done)
                self._bound_pending(pending, on_done=on_write_done)
            self._drain_writes(pending, on_done=on_write_done, wait_all=True)

        self.db.record_run(record_mode, started, self.stats.pages,
                           self.stats.topics, self.stats.posts,
                           self.stats.errors)
        self.db.set_state("last_latest_run", utcnow())
        return self.stats

    def run_backfill(self, max_category_pages: int | None = None,
                     category_ids: list[int] | None = None) -> ScrapeStats:
        """Full crawl, resumable via scrape_state cursors.

        Cursor per category: next topic-list page to process. All
        topics on a list page are scraped in parallel (every post
        page); the category cursor advances only after every topic
        write succeeded, so an interrupted/failed page is retried on
        the next run and per-topic cursors skip finished pages.
        """
        started = utcnow()
        self.stats = ScrapeStats()
        categories = self.scrape_categories()
        if category_ids:
            categories = [c for c in categories if c["id"] in category_ids]
        category_cursors = self.db.get_states(
            [f"category_page:{c['id']}" for c in categories])

        with self._writes():
            for category in categories:
                if self._stop.is_set():
                    break
                key = f"category_page:{category['id']}"
                raw = category_cursors.get(key, "1")
                if raw == "done":
                    continue
                try:
                    page = max(1, int(raw or 1))
                except ValueError:
                    page = 1
                pages_done = 0
                while not self._stop.is_set():
                    if max_category_pages is not None \
                            and pages_done >= max_category_pages:
                        break
                    try:
                        html = self.fetcher.get(
                            f"/discuss/{category['id']}/?page={page}")
                    except urllib.error.HTTPError as exc:
                        if exc.code == 404:
                            self.db.set_state(key, "done")
                            break
                        raise
                    self.stats.inc(pages=1)
                    topics = parser.parse_topic_list(html, category["id"])
                    if not topics:
                        self.db.set_state(key, "done")
                        break
                    # Dedupe topics repeated on one list page.
                    topics = list({t["id"]: t for t in topics}.values())
                    topic_write = self._submit_write(
                        lambda topics=topics: (
                            self.db.upsert_topics(topics),
                            self.stats.inc(topics=len(topics))))

                    cursors = self.db.get_states(
                        [f"topic_page:{t['id']}" for t in topics])
                    states = []
                    for topic in topics:
                        raw_cursor = cursors.get(
                            f"topic_page:{topic['id']}", "1")
                        if raw_cursor == "done":
                            continue
                        try:
                            start = max(1, int(raw_cursor or 1))
                        except ValueError:
                            start = 1
                        states.append({
                            "topic": topic,
                            "pages": self._topic_pages(topic),
                            "next_cursor": start, "completed": set(),
                            "failed": False, "terminal_404": 0,
                            "persisted": start, "done": False,
                        })
                    self._scrape_topics_parallel(states)
                    topic_write.result()  # topics stored before advancing

                    incomplete = [s for s in states if not s["done"]]
                    page += 1
                    pages_done += 1
                    if incomplete and not self._stop.is_set():
                        # Do not advance: retry this list page next run;
                        # topic cursors skip the pages already stored.
                        self.log(
                            f"backfill category {category['id']} "
                            f"({category['name']}) page {page - 1}: "
                            f"{len(incomplete)} topic(s) incomplete, "
                            f"cursor held for retry; posts so far "
                            f"{self.stats.posts}")
                        break
                    if self._stop.is_set():
                        break
                    # Checkpoint only after the whole page is stored.
                    self.db.set_state(key, str(page))
                    self.log(f"backfill category {category['id']} "
                             f"({category['name']}) page {page - 1} done; "
                             f"posts so far {self.stats.posts}")
                    if page > parser.max_page(html):
                        self.db.set_state(key, "done")
                        break
        self.db.record_run("backfill", started, self.stats.pages,
                           self.stats.topics, self.stats.posts,
                           self.stats.errors)
        if not self._stop.is_set() and self.backfill_status()["complete"]:
            self.db.set_state("backfill_complete_at", utcnow())
        return self.stats

    def run_sample(self) -> ScrapeStats:
        """Tiny polite test: categories + 1 category + 3 topics."""
        categories = self.scrape_categories()
        # Prefer a busy category (Help with Scripts = 7) if present.
        chosen = next((c for c in categories if c["id"] == 7),
                      categories[0] if categories else None)
        if not chosen:
            raise RuntimeError("no categories parsed — markup may have changed")
        return self.run_latest(max_topics_per_category=3,
                               category_ids=[chosen["id"]],
                               categories=categories)

    def backfill_status(self) -> dict:
        """Is every known category fully backfilled? (DB state only.)"""
        categories = self.db.categories()
        if not categories:
            return {"complete": False, "categories": 0, "done": 0}
        cursors = self.db.get_states(
            [f"category_page:{c['id']}" for c in categories])
        done = sum(1 for c in categories
                   if cursors.get(f"category_page:{c['id']}") == "done")
        return {"complete": done == len(categories),
                "categories": len(categories), "done": done}

    def run_reindex(self, max_topics_per_category: int | None = None
                    ) -> ScrapeStats:
        """Incremental pass from the newest end after a full backfill.

        Re-checks the first topic-list page of every category (where new
        topics and bumped topics appear) and the newest post page of
        each recently-active topic, upserting anything new. Recorded as
        mode 'reindex' so admin/stats can tell it from a manual latest.
        """
        stats = self.run_latest(
            record_mode="reindex",
            max_topics_per_category=max_topics_per_category
            or getattr(CONFIG, "reindex_topics_per_category", 25))
        self.db.set_state("last_reindex_run", utcnow())
        return stats

    def reset_cursors(self) -> None:
        self.db.execute(
            "DELETE FROM scrape_state WHERE key LIKE 'category_page:%' "
            "OR key LIKE 'topic_page:%'")


def stats_json(stats: ScrapeStats) -> str:
    return json.dumps({
        "pages": stats.pages, "topics": stats.topics,
        "posts": stats.posts, "errors": stats.errors,
    })
