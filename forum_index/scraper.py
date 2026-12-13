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
  * CPU budget: SCRAPE_CPU_FRACTION (default 1.0) of all cores run as
    worker PROCESSES during backfill -- every effective core, where
    effective cores honour affinity + cgroup quota. Each process runs
    many fetch threads (~4x the configured req/s in flight in total),
    so while some threads wait on the network others parse
    HTML->BBCode on that core (no GIL ceiling) and the machine stays
    saturated until backfill completes. Reindex/latest then drop to
    SCRAPE_CPU_FRACTION_AFTER_BACKFILL (default 0.7). One shared
    cross-process RateLimiter still caps the TOTAL request rate.
    Single-process thread fallback on Render/small CPU
    (SCRAPE_CPU_FRACTION=0, SCRAPE_PROCESSES=1, or <2 effective cores).
  * SCRAPE_WORKERS fetch threads overlap network latency,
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
    DB_FLUSH_SECONDS (default 10; early on RAM caps, pause, shutdown,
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
import multiprocessing
import os
import queue
import signal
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


class _Value:
    """Plain .value holder so local state mirrors mp.Value's API."""
    __slots__ = ("value",)

    def __init__(self, value):
        self.value = value


class _LimiterState:
    """Rate-limiter state, either process-local or shared (spawn ctx).

    Shared state is what makes the limiter aggregate across worker
    processes: every fetch thread in every process (plus the main
    process) draws tokens from the same bucket, a 429 pause stops
    everyone, and admin set_rps() wakes everyone at once.
    """

    _GRANT_RING = 1024

    def __init__(self, rps: float, ctx=None):
        if ctx is not None:
            self.cond = ctx.Condition()
            self.rps = ctx.Value("d", _clamp_rps(rps))
            self.tokens = ctx.Value("d", 1.0)
            self.last_refill = ctx.Value("d", time.monotonic())
            self.paused_until = ctx.Value("d", 0.0)
            self.total = ctx.Value("q", 0)
            self.grants = ctx.Array("d", self._GRANT_RING)
        else:
            self.cond = threading.Condition()
            self.rps = _Value(_clamp_rps(rps))
            self.tokens = _Value(1.0)
            self.last_refill = _Value(time.monotonic())
            self.paused_until = _Value(0.0)
            self.total = _Value(0)
            self.grants = [0.0] * self._GRANT_RING


class RateLimiter:
    """Shared token-bucket limiter: total rate across all workers.

    Capacity is one token (no bursts). Workers block on a condition,
    so set_rps() from the admin panel wakes them immediately and the
    new rate applies to the very next request — speeding up from
    0.2 to 10 req/s does not wait out previously reserved slots.
    Grant timestamps (ring buffer) feed the measured req/s readout.
    With a shared _LimiterState the same bucket spans processes.
    """

    def __init__(self, rps: float, state: _LimiterState | None = None):
        self._state = state if state is not None else _LimiterState(rps)
        self._interval_override: float | None = None

    @property
    def rps(self) -> float:
        return self._state.rps.value

    @rps.setter
    def rps(self, value: float) -> None:
        self._state.rps.value = _clamp_rps(value)

    @property
    def interval(self) -> float:
        if self._interval_override is not None:
            return self._interval_override
        return 1.0 / self.rps

    @interval.setter
    def interval(self, value: float) -> None:
        self._interval_override = value

    @property
    def total_grants(self) -> int:
        return int(self._state.total.value)

    def _refill(self, now: float) -> None:
        st = self._state
        elapsed = now - st.last_refill.value
        if elapsed > 0:
            st.tokens.value = min(
                1.0, st.tokens.value + elapsed * st.rps.value)
            st.last_refill.value = now

    def set_rps(self, rps: float) -> float:
        st = self._state
        with st.cond:
            self._refill(time.monotonic())  # settle at the old rate first
            st.rps.value = _clamp_rps(rps)
            st.cond.notify_all()  # wake workers to re-time their wait
            return st.rps.value

    def pause(self, seconds: float) -> None:
        """Global pause (429 Retry-After): every worker waits."""
        st = self._state
        with st.cond:
            st.paused_until.value = max(
                st.paused_until.value,
                time.monotonic() + max(0.0, seconds))
            st.cond.notify_all()

    def wait(self) -> None:
        st = self._state
        with st.cond:
            while True:
                now = time.monotonic()
                self._refill(now)
                if st.tokens.value >= 1.0 and now >= st.paused_until.value:
                    st.tokens.value -= 1.0
                    st.total.value += 1
                    st.grants[st.total.value % len(st.grants)] = now
                    return
                wait_for = (1.0 - st.tokens.value) / st.rps.value
                if st.paused_until.value > now:
                    wait_for = max(wait_for, st.paused_until.value - now)
                st.cond.wait(timeout=max(0.001, wait_for))

    def measured_rps(self, window: float = 10.0) -> float:
        """Actual granted requests/sec over the last `window` seconds.

        While grants are flowing this is (grants-1)/(last-first), which
        reads the true steady rate without the first-token skew; once
        idle it decays as count/window.
        """
        now = time.monotonic()
        with self._state.cond:
            grants = sorted(
                t for t in self._state.grants if now - window <= t <= now)
            rps = self._state.rps.value
        if len(grants) >= 2 and now - grants[-1] <= 2.0 / rps:
            span = grants[-1] - grants[0]
            if span > 0:
                return round((len(grants) - 1) / span, 2)
        return round(len(grants) / window, 2) if grants else 0.0


def _cgroup_cpu_limit() -> float | None:
    """CPU quota in cores from cgroup v2/v1, or None if unlimited.

    Render free reports the host's core count but quotas ~0.1 CPU;
    sizing worker processes from os.cpu_count() there would spawn a
    process per host core onto a tenth of a core.
    """
    try:  # cgroup v2: "<quota|max> <period>"
        parts = open("/sys/fs/cgroup/cpu.max").read().split()
        if len(parts) == 2 and parts[0] != "max":
            return int(parts[0]) / int(parts[1])
        if len(parts) == 2:
            return None
    except (OSError, ValueError, ZeroDivisionError):
        pass
    try:  # cgroup v1
        quota = int(open(
            "/sys/fs/cgroup/cpu/cpu.cfs_quota_us").read())
        period = int(open(
            "/sys/fs/cgroup/cpu/cpu.cfs_period_us").read())
        if quota > 0 and period > 0:
            return quota / period
    except (OSError, ValueError):
        pass
    return None


def effective_cpu_cores() -> float:
    """Usable cores: affinity count, capped by any cgroup CPU quota."""
    try:
        cores = float(len(os.sched_getaffinity(0)))
    except (AttributeError, OSError):
        cores = float(os.cpu_count() or 1)
    limit = _cgroup_cpu_limit()
    if limit is not None:
        cores = min(cores, limit)
    return max(0.1, cores)


def cpu_worker_count(fraction: float = 1.0, cores: float | None = None,
                     override: int = 0) -> int:
    """Worker processes for a CPU fraction: max(1, round(f * cores)).

    fraction <= 0 or <2 effective cores (Render free, tiny VM) -> 1,
    the single-process thread fallback. An explicit override wins.
    """
    if override and override > 0:
        return max(1, int(override))
    if fraction <= 0:
        return 1
    usable = effective_cpu_cores() if cores is None else float(cores)
    if usable < 2:
        return 1
    return max(1, round(fraction * usable))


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

    def __init__(self, rps: float, user_agent: str,
                 limiter: RateLimiter | None = None):
        self.limiter = limiter if limiter is not None else RateLimiter(rps)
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


class _JobFailure(Exception):
    """Fetch/parse job failed; pages = pages fetched before failing."""

    def __init__(self, error: BaseException, pages: int = 0):
        super().__init__(str(error))
        self.error = error
        self.pages = pages


def _run_job(fetcher: Fetcher, kind: str, payload: dict):
    """One picklable fetch+parse job. Returns (result, pages).

    kind "posts":  payload topic_id/category_id/page -> list[post]
    kind "topics": payload category_id -> list[topic]
    Runs identically in the main process (thread fallback, tests with
    a mocked fetcher) and in worker processes.
    """
    pages = 0
    try:
        if kind == "posts":
            html = fetcher.get(
                f"/discuss/topic/{payload['topic_id']}/"
                f"?page={payload['page']}")
            pages = 1
            return parser.parse_posts(
                html, payload["topic_id"], payload.get("category_id", 0),
                page=payload["page"], per_page=POSTS_PER_PAGE), pages
        if kind == "topics":
            html = fetcher.get(f"/discuss/{payload['category_id']}/")
            pages = 1
            return parser.parse_topic_list(
                html, payload["category_id"]), pages
        raise ValueError(f"unknown scrape job kind {kind!r}")
    except BaseException as exc:
        raise _JobFailure(exc, pages) from exc


def _mp_worker_main(job_queue, result_queue, limiter_state,
                    user_agent: str, threads: int) -> None:
    """Worker-process entry point (spawn).

    Internal fetch threads overlap network latency so this process's
    core stays busy parsing while other threads wait on Scratch; the
    shared limiter state caps the aggregate request rate across all
    processes. Results (parsed posts/topics) go back to the main
    process, which alone touches DB/cache/checkpoints.
    """
    signal.signal(signal.SIGINT, signal.SIG_IGN)  # parent owns Ctrl-C
    fetcher = Fetcher(10.0, user_agent,
                      limiter=RateLimiter(10.0, state=limiter_state))

    def execute(job):
        job_id, kind, payload = job
        try:
            result, pages = _run_job(fetcher, kind, payload)
            result_queue.put((job_id, True, result, pages, None))
        except _JobFailure as failure:
            exc = failure.error
            result_queue.put((job_id, False, None, failure.pages, {
                "code": getattr(exc, "code", None),
                "type": type(exc).__name__,
                "message": str(exc),
            }))
        except BaseException as exc:  # never lose a job silently
            result_queue.put((job_id, False, None, 0, {
                "code": getattr(exc, "code", None),
                "type": type(exc).__name__,
                "message": str(exc),
            }))

    with concurrent.futures.ThreadPoolExecutor(
            max_workers=max(1, threads),
            thread_name_prefix="scrape-fetch") as pool:
        while True:
            job = job_queue.get()
            if job is None:  # sentinel: drain in-flight, then exit
                break
            pool.submit(execute, job)


class _MpFetchPool:
    """Spawned fetch/parse worker processes sharing one rate limiter."""

    _JOB_DEADLINE_SECONDS = 240.0  # fetch retries cap ~100s; safety net
    _MAX_RESPAWNS = 20

    def __init__(self, processes: int, threads_per_process: int,
                 limiter_state: _LimiterState, user_agent: str, log=print):
        self.processes = max(1, processes)
        self.threads_per_process = max(1, threads_per_process)
        self._limiter_state = limiter_state
        self._user_agent = user_agent
        self.log = log
        self._ctx = multiprocessing.get_context("spawn")
        self._job_queue = None
        self._result_queue = None
        self._workers: list = []
        self._respawns = 0
        self._closed = False

    @property
    def capacity(self) -> int:
        """Jobs to keep dispatched so no fetch thread ever starves."""
        return self.processes * (self.threads_per_process + 2)

    def start(self) -> None:
        if self._workers:
            return
        self._job_queue = self._ctx.Queue(maxsize=4096)
        self._result_queue = self._ctx.Queue()
        for _ in range(self.processes):
            self._spawn()

    def _spawn(self) -> None:
        proc = self._ctx.Process(
            target=_mp_worker_main,
            args=(self._job_queue, self._result_queue,
                  self._limiter_state, self._user_agent,
                  self.threads_per_process),
            name="scrape-worker", daemon=True)
        proc.start()
        self._workers.append(proc)

    def ensure_alive(self) -> int:
        """Respawn crashed workers; return how many are alive.

        In-flight jobs of a crashed worker hit the coordinator
        deadline and error out (cursors hold, pages retry). If no
        worker can stay alive, the coordinator fails fast instead
        of waiting out the deadline.
        """
        alive = []
        for proc in self._workers:
            if proc.is_alive():
                alive.append(proc)
            else:
                proc.join(timeout=0)
                self.log(f"scrape worker exited ({proc.exitcode})")
        self._workers = alive
        while len(self._workers) < self.processes and not self._closed \
                and self._respawns < self._MAX_RESPAWNS:
            self._respawns += 1
            self.log(f"respawning scrape worker ({self._respawns})")
            self._spawn()
        return sum(1 for proc in self._workers if proc.is_alive())

    def submit(self, job_id: int, kind: str, payload: dict) -> None:
        self._job_queue.put((job_id, kind, payload))

    def get_result(self, timeout: float = 0.5):
        try:
            return self._result_queue.get(timeout=timeout)
        except queue.Empty:
            return None

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if not self._workers:
            return
        for _ in self._workers:
            try:
                self._job_queue.put(None)
            except Exception:
                pass
        deadline = time.monotonic() + 10
        for proc in self._workers:
            proc.join(timeout=max(0.0, deadline - time.monotonic()))
        for proc in self._workers:
            if proc.is_alive():
                proc.terminate()
        for proc in self._workers:
            proc.join(timeout=5)
        self._workers = []
        for q in (self._job_queue, self._result_queue):
            try:
                q.cancel_join_thread()
                q.close()
            except Exception:
                pass


class Scraper:
    def __init__(self, db: Database, cache=None, rps: float | None = None,
                 workers: int | None = None,
                 write_concurrency: int | None = None,
                 queue_size: int | None = None, log=print,
                 cpu_fraction: float | None = None,
                 cpu_mode: str = "backfill",
                 processes: int | None = None,
                 threads_per_process: int | None = None):
        self.db = db
        self.cache = cache
        self.log = log
        # --- CPU budget: 100% of cores in backfill, 70% after -------
        self.cpu_cores = effective_cpu_cores()
        self.cpu_mode = cpu_mode or "backfill"
        if cpu_fraction is None:
            if self.cpu_mode == "backfill":
                cpu_fraction = getattr(CONFIG, "scrape_cpu_fraction", 1.0)
            else:
                cpu_fraction = getattr(
                    CONFIG, "scrape_cpu_fraction_after_backfill", 0.7)
                # SCRAPE_CPU_FRACTION=0 (Render/small CPU) disables the
                # pool in every phase, not just backfill.
                if getattr(CONFIG, "scrape_cpu_fraction", 1.0) <= 0:
                    cpu_fraction = 0.0
        self.cpu_fraction = max(0.0, min(cpu_fraction, 1.0))
        override = processes if processes is not None else getattr(
            CONFIG, "scrape_processes", 0)
        self.process_workers = cpu_worker_count(
            self.cpu_fraction, cores=self.cpu_cores, override=override)
        self.multiprocess = self.process_workers > 1
        initial_rps = rps if rps is not None else CONFIG.scrape_rps
        wanted_threads = threads_per_process \
            if threads_per_process is not None else getattr(
                CONFIG, "scrape_threads_per_process", 0)
        if wanted_threads and wanted_threads > 0:
            self.threads_per_process = max(1, min(wanted_threads, 64))
        else:
            # Saturate, don't trickle: ~4 in-flight fetches per
            # configured req/s (50 req/s -> 200 pages in flight, so
            # ~0.5-2s page latency still leaves parse work queued on
            # every core), at least 128 total at full-CPU backfill.
            # The old ~96 total / 32-per-process cap left cores idle
            # waiting on the network at 50 req/s.
            target_inflight = max(
                128 if self.cpu_fraction >= 1.0 else 96,
                math.ceil(initial_rps * 4))
            self.threads_per_process = max(6, min(
                64, math.ceil(target_inflight / self.process_workers)))
        # One limiter for main + every worker process/thread: the
        # aggregate request rate never exceeds SCRAPE_RPS.
        self._limiter_state = _LimiterState(
            initial_rps,
            ctx=multiprocessing.get_context("spawn")
            if self.multiprocess else None)
        self.fetcher = Fetcher(
            initial_rps, CONFIG.user_agent,
            limiter=RateLimiter(initial_rps, state=self._limiter_state))
        self._pool: _MpFetchPool | None = None
        self._job_seq = 0
        self.workers = max(1, min(
            workers if workers is not None
            else getattr(CONFIG, "scrape_workers", 32), 128))
        wanted_writers = max(1, min(
            write_concurrency if write_concurrency is not None
            else getattr(CONFIG, "write_concurrency", 8), 32))
        if self.multiprocess and write_concurrency is None:
            # Parsed pages arrive far faster from many cores; writers
            # mostly buffer+cache, so scale them with the processes
            # (Turso pipeline concurrency is capped separately in db).
            wanted_writers = max(wanted_writers,
                                 min(32, self.process_workers * 4))
        # SQLite serialises writes anyway; extra writers only contend.
        db_cap = getattr(db, "effective_write_concurrency", wanted_writers)
        self.write_concurrency = max(1, min(wanted_writers, db_cap))
        self.queue_size = max(1, min(
            queue_size if queue_size is not None
            else getattr(CONFIG, "scrape_queue_size", 32), 512))
        if self.multiprocess and queue_size is None:
            # A 32-deep write queue backpressures the coordinator and
            # stalls fetchers when flushes run; size it to the pool.
            self.queue_size = max(self.queue_size, min(
                1024, self.process_workers
                * (self.threads_per_process + 2)))
        self.stats = ScrapeStats()
        self._stop = threading.Event()
        self._pipeline: WritePipeline | None = None
        self._category_names: dict[int, str] = {}
        if self.multiprocess:
            self.log(
                f"scraper CPU budget ({self.cpu_mode}): "
                f"{self.process_workers} worker processes x "
                f"{self.threads_per_process} fetch threads "
                f"({self.cpu_fraction:.0%} of {self.cpu_cores:g} cores), "
                f"rate cap {self.fetcher.limiter.rps:g} req/s total")
        else:
            self.log(
                f"scraper single-process fallback "
                f"({self.cpu_cores:g} effective cores, "
                f"fraction {self.cpu_fraction:g})")

    def stop(self) -> None:
        self._stop.set()

    def close(self) -> None:
        """Stop worker processes (idempotent; phase end / shutdown)."""
        if self._pool is not None:
            self._pool.close()
            self._pool = None

    def cpu_status(self) -> dict:
        return {
            "cpu_cores": round(self.cpu_cores, 2),
            "cpu_fraction": self.cpu_fraction,
            "cpu_mode": self.cpu_mode,
            "cpu_fraction_backfill": getattr(
                CONFIG, "scrape_cpu_fraction", 1.0),
            "cpu_fraction_after_backfill": getattr(
                CONFIG, "scrape_cpu_fraction_after_backfill", 0.7),
            "scrape_queue_size": self.queue_size,
            "scrape_write_concurrency": self.write_concurrency,
            "scrape_processes": self.process_workers,
            "scrape_threads_per_process": self.threads_per_process,
            "scrape_multiprocess": self.multiprocess,
            "scrape_fetch_threads": (
                self.process_workers * self.threads_per_process
                if self.multiprocess else self.workers),
        }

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

    # -- bounded parallel fetch+parse -------------------------------------
    def _parallel_jobs(self, items, kind: str, payload_fn):
        """Yield (item, result, error) as fetch+parse jobs complete.

        Items are pulled lazily and in-flight jobs are bounded, so
        generators over huge topic/page ranges stay O(1) memory.
        After stop(), no new jobs start; in-flight ones drain.
        Multiprocess: jobs run on the worker pool (100% of cores
        in backfill, 70% after).
        Fallback: threads in this process (Render/small CPU/tests).
        """
        if self.multiprocess:
            yield from self._parallel_mp(items, kind, payload_fn)
        else:
            yield from self._parallel_threads(items, kind, payload_fn)

    def _parallel_threads(self, items, kind: str, payload_fn):
        iterator = iter(items)
        # Fetch latency (~0.5-1s/page) is the bottleneck, not the
        # limiter: size threads for the configured rate so measured
        # reaches configured. Cap protects a <2-core box's website.
        cap = 16 if self.cpu_cores < 2 else 128
        effective_workers = max(1, min(cap, max(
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
                    inflight[pool.submit(
                        _run_job, self.fetcher, kind,
                        payload_fn(item))] = item
                if not inflight:
                    break
                done, _ = concurrent.futures.wait(
                    inflight,
                    return_when=concurrent.futures.FIRST_COMPLETED)
                for future in done:
                    item = inflight.pop(future)
                    try:
                        result, pages = future.result()
                        self.stats.inc(pages=pages)
                        yield item, result, None
                    except _JobFailure as failure:
                        self.stats.inc(pages=failure.pages)
                        yield item, None, failure.error
                    except BaseException as exc:
                        yield item, None, exc

    def _parallel_mp(self, items, kind: str, payload_fn):
        if self._pool is None:
            self._pool = _MpFetchPool(
                self.process_workers, self.threads_per_process,
                self._limiter_state, CONFIG.user_agent, log=self.log)
            self._pool.start()
        pool = self._pool
        iterator = iter(items)
        inflight: dict[int, tuple[object, float]] = {}
        exhausted = False
        while inflight or not exhausted:
            while not exhausted and not self._stop.is_set() \
                    and len(inflight) < pool.capacity:
                try:
                    item = next(iterator)
                except StopIteration:
                    exhausted = True
                    break
                self._job_seq += 1
                job_id = self._job_seq
                pool.submit(job_id, kind, payload_fn(item))
                inflight[job_id] = (item, time.monotonic())
            if not inflight:
                break
            if pool.ensure_alive() == 0:
                for job_id, (item, _sent) in list(inflight.items()):
                    inflight.pop(job_id)
                    yield item, None, RuntimeError(
                        "scrape worker processes unavailable")
                break
            message = pool.get_result(timeout=0.5)
            if message is None:
                # Safety net: a job lost with a crashed worker must
                # error out (cursor holds, page retries) not hang.
                now = time.monotonic()
                overdue = [job_id for job_id, (_item, sent)
                           in inflight.items()
                           if now - sent
                           > _MpFetchPool._JOB_DEADLINE_SECONDS]
                for job_id in overdue:
                    item, _sent = inflight.pop(job_id)
                    yield item, None, RuntimeError(
                        "scrape worker job timed out")
                continue
            job_id, ok, result, pages, error = message
            entry = inflight.pop(job_id, None)
            if entry is None:
                continue  # late result for a timed-out job
            item = entry[0]
            self.stats.inc(pages=pages)
            if ok:
                yield item, result, None
            elif error and error.get("code"):
                yield item, None, urllib.error.HTTPError(
                    "", int(error["code"]),
                    error.get("message", ""), None, None)
            else:
                yield item, None, RuntimeError(
                    f"{(error or {}).get('type', 'Error')}: "
                    f"{(error or {}).get('message', 'worker error')}")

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
            for _item, posts, error in self._parallel_jobs(
                    pages, "posts",
                    lambda page: {"topic_id": topic["id"],
                                  "category_id": topic.get(
                                      "category_id", 0),
                                  "page": page}):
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
        # Pages already fully indexed in the DB (restart frontier)
        # count as completed: cursor advances over them and jobs
        # skip them, so a restart resumes at new posts instead of
        # re-fetching duplicates from page 1.
        for state in states:
            skip = state.get("skip_pages") or set()
            state["completed"].update(
                p for p in skip if p >= state["next_cursor"])
            while state["next_cursor"] in state["completed"]:
                state["completed"].discard(state["next_cursor"])
                state["next_cursor"] += 1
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
                            or state["terminal_404"] \
                            or page in (state.get("skip_pages")
                                        or set()):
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

        for (state, page), posts, error in self._parallel_jobs(
                jobs(), "posts",
                lambda job: {"topic_id": job[0]["topic"]["id"],
                             "category_id": job[0]["topic"].get(
                                 "category_id", 0),
                             "page": job[1]}):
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

            for category, topics, error in self._parallel_jobs(
                    categories, "topics",
                    lambda category: {"category_id": category["id"]}):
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

            for (topic, page), posts, error in self._parallel_jobs(
                    jobs, "posts",
                    lambda job: {"topic_id": job[0]["id"],
                                 "category_id": job[0].get(
                                     "category_id", 0),
                                 "page": job[1]}):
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

        self._record_run(record_mode, started)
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
                    # Skip topics already fully indexed even if their
                    # cursor was lost (restart before checkpoints
                    # persisted): re-scraping them re-upserts only
                    # duplicates and the posts count stays frozen
                    # for the whole redo. New replies after this
                    # list fetch are caught by reindex/latest.
                    try:
                        indexed = self.db.topic_post_counts(
                            [t["id"] for t in topics])
                        full_pages = self.db.topic_full_pages(
                            [t["id"] for t in topics],
                            per_page=POSTS_PER_PAGE)
                    except Exception:
                        indexed = {}
                        full_pages = {}
                    states = []
                    for topic in topics:
                        raw_cursor = cursors.get(
                            f"topic_page:{topic['id']}", "1")
                        if raw_cursor == "done":
                            continue
                        expected = int(topic.get("replies", 0)) + 1
                        if expected > 1 and indexed.get(
                                topic["id"], 0) >= expected:
                            self.db.set_state(
                                f"topic_page:{topic['id']}", "done")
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
                            "skip_pages": full_pages.get(
                                topic["id"], set()),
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
        self._record_run("backfill", started)
        if not self._stop.is_set() and self.backfill_status()["complete"]:
            self.db.set_state("backfill_complete_at", utcnow())
        return self.stats

    def _record_run(self, mode: str, started: str) -> None:
        """Best-effort scrape_runs row. Recording used to force a full
        synchronous buffer flush; two timed-out Turso statements there
        aborted an otherwise finished background scrape. The rows
        themselves stay buffered and the async flush worker retries
        them -- a missing history row must never kill the lifecycle."""
        try:
            self.db.record_run(mode, started, self.stats.pages,
                               self.stats.topics, self.stats.posts,
                               self.stats.errors)
        except Exception as exc:
            self.log(f"record_run({mode}) failed, continuing: {exc}")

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
