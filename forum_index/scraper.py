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
  * SCRAPE_WORKERS (default 32) fetch threads overlap network
    latency, HTML parsing and write latency. They share ONE
    RateLimiter, so the total request rate to Scratch never exceeds
    SCRAPE_RPS (default 50, admin max 100) no matter how many
    workers run. Retries also consume rate slots, and a 429 pauses
    every worker for Retry-After.
  * Parsed pages go through a bounded write queue
    (SCRAPE_QUEUE_SIZE, default 256) to WRITE_CONCURRENCY writer
    threads, behind a 512-page prefetch window
    (SCRAPE_PREFETCH_PAGES). Backpressure is BYTE-based only:
    prefetch submission pauses near the 100MB DB buffer cap, never
    merely because the write queue is full or a row count is hit,
    so fetchers keep running while writers/flush catch up. The
    queue/window bounds are RAM guards on Render free (512 MB).
  * Backfill skips BBCode conversion (body_text only,
    body_bbcode='') and skips latest-cache inserts entirely;
    reindex/latest convert BBCode and cache recent posts only.
    UI/search fall back to body_text where BBCode is absent.
  * Writers hand parsed pages to the Database write buffer, which
    dedupes by ID and flushes to Turso/SQLite in one batch every
    DB_FLUSH_SECONDS (default 60 seconds; early only at the
    100MB buffer cap; pause/shutdown drain synchronously, admin
    Flush now / phase end queue an async drain; no row cap).
    Fetchers/writers never execute or wait on a flush. Latest/
    reindex posts update the cache the moment a page is scraped,
    so the UI never waits for a flush.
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

import base64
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
import socket
import ssl
import zlib
import random
import re
import sys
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


def multiprocessing_helper_action(argv=None):
    """Detect spawn/resource-tracker re-exec of a frozen binary.

    PyInstaller onefile + spawn re-runs the exe with helper argv
    (``--multiprocessing-fork tracker_fd=14 ...`` or
    ``-c "from multiprocessing.resource_tracker import main;main(3)"``).
    Without interception argparse sees those as the mode positional
    ("invalid choice: 'from multiprocessing.resource_tracker...'")
    and every worker dies. Returns ("fork", None),
    ("resource_tracker", fd) or None for a normal invocation.
    """
    args = [str(a) for a in (sys.argv[1:] if argv is None else argv)]
    joined = " ".join(args)
    if "--multiprocessing-fork" in args:
        return ("fork", None)
    if "multiprocessing.resource_tracker" in joined:
        match = re.search(r"main\(\s*(\d+)\s*\)", joined)
        return ("resource_tracker", int(match.group(1)) if match else None)
    if any(a.startswith("tracker_fd=") for a in args):
        return ("fork", None)
    return None


def handle_multiprocessing_helper(argv=None) -> bool:
    """Run a spawn/resource-tracker helper invocation; True if handled.

    Call FIRST in every entry point, before argparse. freeze_support()
    runs the fork child / tracker for --multiprocessing-fork; the
    bare ``-c ...resource_tracker...`` form (tracker_fd=...) is run
    directly because freeze_support only recognises the fork flag.
    """
    action = multiprocessing_helper_action(argv)
    if action is None:
        return False
    kind, fd = action
    if kind == "resource_tracker" and fd is not None:
        from multiprocessing import resource_tracker
        resource_tracker.main(fd)
        return True
    multiprocessing.freeze_support()
    return True


def prepare_multiprocessing() -> None:
    """freeze_support + spawn start method, safe to call repeatedly."""
    handle_multiprocessing_helper()
    try:
        multiprocessing.set_start_method("spawn")
    except (RuntimeError, ValueError):
        pass  # already set / platform default; get_context("spawn") used


def default_process_workers(fraction, cores, override=0, *,
                            frozen=None, platform=None) -> int:
    """Worker processes, with single-process fallback on frozen Windows.

    A frozen Windows exe re-executes itself per spawn child; until
    SCRAPE_PROCESSES is set explicitly (>1) it runs single-process
    threads instead -- reliable, still parallel fetch, no tracker
    crash loop. Docker/Linux frozen and explicit overrides keep mp.
    """
    if override and int(override) > 0:
        return max(1, int(override))
    frozen = bool(getattr(sys, "frozen", False)) if frozen is None else frozen
    platform = os.name if platform is None else platform
    if frozen and platform == "nt":
        return 1
    return cpu_worker_count(fraction, cores=cores, override=0)



def _clamp_rps(rps: float) -> float:
    return max(0.2, min(float(rps), 100.0))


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


# --- pagination -------------------------------------------------------
# Scratch serves 20 posts per topic page (25 topics per category
# page) and no page-size query parameter is known to work
# (investigated 2026-12-13). 20 is therefore the largest SAFE value:
# guessing a parameter the server ignores would make the scraper
# skip pages and lose posts, and existing topic_page cursors are in
# 20-per-page units. Scraper.probe_posts_per_page() can verify a
# candidate parameter against a big topic before anyone raises
# SCRAPE_POSTS_PER_PAGE + SCRAPE_PAGE_SIZE_PARAM.
POSTS_PER_PAGE = 20
_PAGE_SIZE_CANDIDATES = ("per_page", "posts_per_page", "page_size",
                         "limit", "count")


def topic_page_path(topic_id, page: int, per_page: int = POSTS_PER_PAGE,
                    page_size_param: str = "") -> str:
    path = f"/discuss/topic/{topic_id}/?page={page}"
    if page_size_param and per_page != POSTS_PER_PAGE:
        path += f"&{page_size_param}={per_page}"
    return path


def _valid_page_size_param(name: str) -> str:
    name = (name or "").strip()
    return name if name and all(
        c.isalnum() or c == "_" for c in name) else ""


# --- HTTP -------------------------------------------------------------
# Optional compression decoders: gzip/deflate are stdlib; brotli is
# used only if already installed (never a required dependency), and
# zstd only where the stdlib provides it (Python 3.14+). HTTP/2 is
# deliberately not implemented: the stdlib has no HTTP/2 client and
# hand-rolling HPACK/flow-control/multiplexing is heavy and risky;
# a bounded persistent HTTP/1.1 pool + compression + TLS reuse gets
# the practical win without a heavy dependency.
try:
    import brotli as _brotli
except Exception:  # pragma: no cover - optional dependency
    _brotli = None
try:
    from compression import zstd as _zstd
except Exception:  # pragma: no cover - Python < 3.14
    _zstd = None


def _accept_encoding() -> str:
    encodings = ["gzip", "deflate"]
    if _brotli is not None:
        encodings.append("br")
    if _zstd is not None:
        encodings.append("zstd")
    return ", ".join(encodings)


def _decode_body(raw: bytes, content_encoding: str) -> bytes:
    """Decode Content-Encoding (possibly stacked, applied in order)."""
    for encoding in reversed(
            [e.strip().lower() for e in content_encoding.split(",")
             if e.strip()]):
        if encoding in ("identity", ""):
            continue
        if encoding == "gzip":
            raw = gzip.GzipFile(fileobj=io.BytesIO(raw)).read()
        elif encoding == "deflate":
            try:
                raw = zlib.decompress(raw)
            except zlib.error:
                raw = zlib.decompress(raw, -zlib.MAX_WBITS)
        elif encoding == "br" and _brotli is not None:
            raw = _brotli.decompress(raw)
        elif encoding == "zstd" and _zstd is not None:
            raw = _zstd.decompress(raw)
        else:
            raise ValueError(f"unsupported Content-Encoding {encoding!r}")
    return raw


class _Redirect(Exception):
    def __init__(self, location: str):
        super().__init__(location)
        self.location = location



class ProxyPool:
    """PROXY_URLS rotation (~100 IPs/locations): round-robin per
    request, per-proxy health + exponential backoff on failure.
    Format: comma/semicolon/newline separated
    http://[user:pass@]host:port entries. Empty = direct."""
    PUBLIC = ["direct",
        "prefix:https://api.allorigins.win/raw?url={url}",
        "prefix:https://api.codetabs.com/v1/proxy?quest={url}",
        "prefix:https://api.cors.lol/?url={url}",
        "prefix:https://proxy.cors.dev/{url}"]

    def __init__(self, raw: str | None = None, public: bool | None = None):
        self._i = 0; self._lock = threading.Lock(); self._health = {}
        self.reconfigure(raw, public)

    def reconfigure(self, raw: str | None = None,
                    public: bool | None = None) -> dict:
        """Live-edit rotation (scraper UI): new PROXY_URLS + public
        on/off apply to the next request; health of kept proxies is
        preserved. Returns masked stats (never credentials)."""
        if raw is None:
            raw = os.environ.get("PROXY_URLS", "")
        if public is None:
            public = os.environ.get(
                "PUBLIC_PROXIES", "").lower() in ("1", "true", "yes")
        self.public_enabled = bool(public)
        self.configured_urls = [x.strip() for x in
            str(raw).replace(";", ",").replace("\n", ",").split(",")
            if x.strip()]
        proxies = (list(self.PUBLIC) if public else []) \
            + self.configured_urls
        with self._lock:
            self.proxies = proxies
            self._health = {p: self._health.get(p, {
                "ok": 0, "fail": 0, "backoff_until": 0.0,
                "fails_streak": 0}) for p in proxies}
            self._i = 0
        return self.stats()
    def next(self):
        if not self.proxies: return None  # direct
        now = time.monotonic()
        with self._lock:
            for _ in range(len(self.proxies)):
                proxy = self.proxies[self._i % len(self.proxies)]; self._i += 1
                if self._health[proxy]["backoff_until"] <= now: return proxy
            return min(self.proxies, key=lambda p: self._health[p]["backoff_until"])
    def record(self, proxy, ok: bool):
        if not proxy or proxy not in self._health: return
        with self._lock:
            h = self._health[proxy]
            if ok: h["ok"] += 1; h["fails_streak"] = 0; h["backoff_until"] = 0.0
            else:
                h["fail"] += 1; h["fails_streak"] += 1
                h["backoff_until"] = time.monotonic() + min(300, 2 ** min(h["fails_streak"], 8))
    def stats(self):
        now = time.monotonic()
        with self._lock:
            return {"configured": len(self.proxies),
                    "configured_urls": len(self.configured_urls),
                    "public_enabled": self.public_enabled,
                    "healthy": sum(1 for h in self._health.values() if h["backoff_until"] <= now),
                    "ok": sum(h["ok"] for h in self._health.values()),
                    "fail": sum(h["fail"] for h in self._health.values()),
                    "proxies": [{"host": (p if p == "direct" else urllib.parse.urlsplit(p[7:] if p.startswith("prefix:") else p).hostname),
                                 "port": urllib.parse.urlsplit(p).port,
                                 **{k: h[k] for k in ("ok", "fail")},
                                 "backoff_s": max(0, round(h["backoff_until"] - now, 1))}
                                for p, h in list(self._health.items())[:200]]}

class Fetcher:
    """Thread-safe fetcher; every attempt passes the shared limiter.

    Connections live in a bounded shared pool (keepalive): threads
    check a connection out and return it after fully reading the
    response, so TLS handshakes are paid once per pooled connection
    (<= max_connections per process) instead of once per fetch
    thread. gzip/deflate always; br/zstd when a decoder exists.
    Redirects are followed hop by hop through the rate limiter.
    """

    _IDLE_SECONDS = 60.0

    def __init__(self, rps: float, user_agent: str,
                 limiter: RateLimiter | None = None,
                 max_connections: int = 64, proxy_urls: str | None = None):
        self.proxies = ProxyPool(proxy_urls)
        self.limiter = limiter if limiter is not None else RateLimiter(rps)
        self.user_agent = user_agent
        self.max_connections = max(1, int(max_connections))
        self._pool_cond = threading.Condition()
        self._idle: dict[tuple, list] = {}
        self._pool_total = 0
        self._ssl_context = None
        self._stats = {"requests": 0, "connections_created": 0,
                       "connections_reused": 0,
                       "connections_discarded": 0, "redirects": 0,
                       "compressed_bytes": 0, "decoded_bytes": 0}
        self._encodings: dict[str, int] = {}

    def set_proxies(self, raw=None, public=None) -> dict:
        return self.proxies.reconfigure(raw, public)

    # -- pool ---------------------------------------------------------
    def _checkout(self, key, force_new: bool = False):
        """Return (connection, reused). Waits when the pool is full."""
        deadline = time.monotonic() + 15
        with self._pool_cond:
            while True:
                now = time.monotonic()
                idle = self._idle.get(key, [])
                while idle and not force_new:
                    conn, last_used = idle.pop()
                    if now - last_used <= self._IDLE_SECONDS:
                        self._stats["connections_reused"] += 1
                        return conn, True
                    self._discard_locked(conn)
                if self._pool_total < self.max_connections:
                    self._pool_total += 1
                    self._stats["connections_created"] += 1
                    break
                remaining = deadline - now
                if remaining <= 0:
                    raise TimeoutError("HTTP connection pool exhausted")
                self._pool_cond.wait(timeout=min(remaining, 1.0))
        scheme, host, port = key[:3]
        proxy = key[3] if len(key) > 3 else None
        try:
            if proxy:
                pp = urllib.parse.urlsplit(proxy if "://" in proxy else "http://" + proxy)
                conn = http.client.HTTPConnection(pp.hostname, pp.port or 80, timeout=8)
                if scheme == "https":
                    headers = {}
                    if pp.username:
                        cred = base64.b64encode(f"{urllib.parse.unquote(pp.username)}:{urllib.parse.unquote(pp.password or '')}".encode()).decode()
                        headers["Proxy-Authorization"] = f"Basic {cred}"
                    conn.set_tunnel(host, port, headers=headers)
                    if self._ssl_context is None:
                        self._ssl_context = ssl.create_default_context()
                    conn._context = self._ssl_context  # HTTPS via CONNECT
                    # Wrap after connect below via connect() override:
                    orig_connect = conn.connect
                    def _connect(orig=orig_connect, c=conn):
                        orig()
                        c.sock = self._ssl_context.wrap_socket(c.sock, server_hostname=host)
                    conn.connect = _connect
            elif scheme == "https":
                if self._ssl_context is None:
                    context = ssl.create_default_context()
                    try:
                        context.set_alpn_protocols(["http/1.1"])
                    except Exception:
                        pass
                    self._ssl_context = context
                conn = http.client.HTTPSConnection(
                    host, port, timeout=8, context=self._ssl_context)
            else:
                conn = http.client.HTTPConnection(host, port, timeout=8)
            # Connect now (TLS handshake once per pooled connection)
            # and disable Nagle: small GET + delayed ACK otherwise
            # adds ~40ms to every reused-connection request.
            conn.connect()
            if conn.sock is not None:
                conn.sock.setsockopt(
                    socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except BaseException:
            with self._pool_cond:
                self._pool_total -= 1
                self._pool_cond.notify()
            raise
        return conn, False

    def _discard_locked(self, conn) -> None:
        self._pool_total -= 1
        self._stats["connections_discarded"] += 1
        try:
            conn.close()
        except Exception:
            pass

    def _checkin(self, key, conn, reusable: bool) -> None:
        with self._pool_cond:
            if reusable:
                self._idle.setdefault(key, []).append(
                    (conn, time.monotonic()))
            else:
                self._discard_locked(conn)
            self._pool_cond.notify()

    def close(self) -> None:
        with self._pool_cond:
            for idle in self._idle.values():
                for conn, _last in idle:
                    self._discard_locked(conn)
            self._idle.clear()
            self._pool_cond.notify_all()

    def stats(self) -> dict:
        with self._pool_cond:
            return {**self._stats,
                    "pool_max_connections": self.max_connections,
                    "pool_total": self._pool_total,
                    "pool_idle": sum(len(v) for v in self._idle.values()),
                    "encodings": dict(self._encodings),
                    "accept_encoding": _accept_encoding(), "proxies": self.proxies.stats()}

    # -- fetching -------------------------------------------------------
    def _fetch_once(self, url: str) -> str:
        """One GET (no redirect following; raises _Redirect)."""
        entry = self.proxies.next()
        if entry and entry.startswith("prefix:"):
            template = entry[7:]
            url = template.format(
                url=urllib.parse.quote(url, safe="")) \
                if "{url}" in template else template + url
        parts = urllib.parse.urlsplit(url)
        scheme = parts.scheme or "https"
        host = parts.hostname or ""
        port = parts.port or (443 if scheme == "https" else 80)
        proxy = None if entry in (None, "direct") or \
            (entry or "").startswith("prefix:") else entry
        key = (scheme, host, port, proxy)
        path = parts.path or "/"
        if parts.query:
            path += "?" + parts.query
        force_new = False
        for stale_retry in range(2):
            conn, reused = self._checkout(key, force_new=force_new)
            try:
                req_path, headers = path, {
                    "User-Agent": self.user_agent, "Accept": "text/html",
                    "Accept-Encoding": _accept_encoding(),
                    "Connection": "keep-alive"}
                if proxy and scheme == "http":
                    req_path = url
                    pp = urllib.parse.urlsplit(proxy if "://" in proxy else "http://" + proxy)
                    if pp.username:
                        cred = base64.b64encode(f"{urllib.parse.unquote(pp.username)}:{urllib.parse.unquote(pp.password or '')}".encode()).decode()
                        headers["Proxy-Authorization"] = f"Basic {cred}"
                conn.request("GET", req_path, headers=headers)
                resp = conn.getresponse()
                raw = resp.read()
            except (http.client.RemoteDisconnected, BrokenPipeError,
                    ConnectionResetError) as exc:
                self._checkin(key, conn, reusable=False)
                # Server closed an idle pooled connection: retry once
                # on a fresh one inside the same limiter grant (GET
                # is idempotent). A fresh connection failing is real.
                if reused and stale_retry == 0:
                    force_new = True
                    continue
                raise
            except BaseException:
                self.proxies.record(entry, False)
                self._checkin(key, conn, reusable=False)
                raise
            self._checkin(key, conn, reusable=not resp.will_close)
            encoding = resp.getheader("Content-Encoding") or "identity"
            with self._pool_cond:
                self._stats["requests"] += 1
                self._stats["compressed_bytes"] += len(raw)
                self._encodings[encoding] = \
                    self._encodings.get(encoding, 0) + 1
            if resp.status in (301, 302, 303, 307, 308):
                location = resp.getheader("Location")
                if location:
                    with self._pool_cond:
                        self._stats["redirects"] += 1
                    raise _Redirect(
                        urllib.parse.urljoin(url, location))
            if resp.status >= 400:
                if resp.status in (407, 429, 502, 503):
                    self.proxies.record(entry, False)
                raise urllib.error.HTTPError(
                    url, resp.status, resp.reason, resp.headers, None)
            self.proxies.record(entry, True)
            decoded = _decode_body(raw, encoding)
            with self._pool_cond:
                self._stats["decoded_bytes"] += len(decoded)
            return decoded.decode("utf-8", errors="replace")
        raise RuntimeError(f"fetch failed {url}")  # pragma: no cover

    def get(self, path: str, retries: int = 3) -> str:
        url = path if path.startswith("http") else BASE + path
        last_error: Exception | None = None
        redirects = 0
        attempt = 0
        while attempt <= retries:
            self.limiter.wait()
            try:
                return self._fetch_once(url)
            except _Redirect as redirect:
                # Each hop consumes its own limiter grant (loop top)
                # and does not count as a failure retry.
                redirects += 1
                if redirects > 3:
                    raise urllib.error.HTTPError(
                        url, 310, "too many redirects", None, None)
                url = redirect.location
                continue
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
                    http.client.HTTPException, ValueError) as exc:
                last_error = exc
                if attempt == retries:
                    raise
                time.sleep(0.2 * (attempt + 1))  # transient: do not stall workers
            attempt += 1
        raise RuntimeError(f"fetch failed {url}: {last_error}")


class WritePipeline:
    """Bounded queue + writer threads issuing concurrent DB writes.

    submit() blocks only when the (256-page default) queue is full:
    a RAM bound for the coordinator, not fetcher backpressure --
    the prefetch producer/fetchers keep filling the 512-page window
    meanwhile, and submission gating is byte-cap based. Each job
    returns a Future so callers can checkpoint after the write.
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
            per_page = payload.get("per_page", POSTS_PER_PAGE)
            html = fetcher.get(topic_page_path(
                payload["topic_id"], payload["page"], per_page,
                payload.get("page_size_param", "")))
            pages = 1
            return parser.parse_posts(
                html, payload["topic_id"], payload.get("category_id", 0),
                page=payload["page"], per_page=per_page,
                include_bbcode=payload.get("include_bbcode", True)), pages
        if kind == "topics":
            html = fetcher.get(f"/discuss/{payload['category_id']}/")
            pages = 1
            return parser.parse_topic_list(
                html, payload["category_id"]), pages
        raise ValueError(f"unknown scrape job kind {kind!r}")
    except BaseException as exc:
        raise _JobFailure(exc, pages) from exc


def _mp_worker_main(job_queue, result_queue, limiter_state,
                    user_agent: str, threads: int,
                    http_connections: int = 64) -> None:
    """Worker-process entry point (spawn).

    Internal fetch threads overlap network latency so this process's
    core stays busy parsing while other threads wait on Scratch; the
    shared limiter state caps the aggregate request rate across all
    processes. Results (parsed posts/topics) go back to the main
    process, which alone touches DB/cache/checkpoints.
    """
    signal.signal(signal.SIGINT, signal.SIG_IGN)  # parent owns Ctrl-C
    fetcher = Fetcher(10.0, user_agent,
                      limiter=RateLimiter(10.0, state=limiter_state),
                      max_connections=http_connections)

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
                 limiter_state: _LimiterState, user_agent: str, log=print,
                 http_connections: int = 64):
        self.processes = max(1, processes)
        self.threads_per_process = max(1, threads_per_process)
        self.http_connections = http_connections
        self._limiter_state = limiter_state
        self._user_agent = user_agent
        self.log = log
        self._ctx = multiprocessing.get_context("spawn")
        self._job_queue = None
        self._result_queue = None
        self._workers: list = []
        self._respawns = 0
        self.deaths = 0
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
                  self.threads_per_process, self.http_connections),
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
                self.deaths += 1
                self.log(f"scrape worker exited ({proc.exitcode})")
        self._workers = alive
        while len(self._workers) < self.processes and not self._closed \
                and self._respawns < self._MAX_RESPAWNS:
            self._respawns += 1
            self.log(f"respawning scrape worker ({self._respawns})")
            self._spawn()
        return sum(1 for proc in self._workers if proc.is_alive())

    def alive_count(self) -> int:
        return sum(1 for p in self._workers if p.is_alive())

    def wait_healthy(self, timeout: float = 1.0) -> bool:
        """Preflight: frozen-binary workers that crash on helper argv
        die within milliseconds. Wait briefly; healthy = all alive
        at the end (normal workers just idle on the job queue)."""
        deadline = time.monotonic() + max(0.0, timeout)
        while time.monotonic() < deadline:
            if self.alive_count() < self.processes:
                return False
            time.sleep(0.05)
        return self.alive_count() >= self.processes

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
        # Active scrape phase for BBCode/cache skipping; run_*
        # methods set it, cpu_mode is the construction-time phase.
        self._active_mode = cpu_mode or "backfill"
        # --- CPU budget: 100% of cores in backfill, 70% after -------
        self.cpu_cores = effective_cpu_cores()
        self.cpu_mode = cpu_mode or "backfill"
        if cpu_fraction is None:
            if self.cpu_mode == "backfill":
                cpu_fraction = getattr(CONFIG, "scrape_cpu_fraction", 0.7)
            else:
                cpu_fraction = getattr(
                    CONFIG, "scrape_cpu_fraction_after_backfill", 0.3)
                # SCRAPE_CPU_FRACTION=0 (Render/small CPU) disables the
                # pool in every phase, not just backfill.
                if getattr(CONFIG, "scrape_cpu_fraction", 0.7) <= 0:
                    cpu_fraction = 0.0
        self.cpu_fraction = max(0.0, min(cpu_fraction, 1.0))
        override = processes if processes is not None else getattr(
            CONFIG, "scrape_processes", 0)
        self.process_workers = default_process_workers(
            self.cpu_fraction, self.cpu_cores, override=override)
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
        self.posts_per_page = max(1, min(
            int(getattr(CONFIG, "scrape_posts_per_page", POSTS_PER_PAGE)
                or POSTS_PER_PAGE), 200))
        self.page_size_param = _valid_page_size_param(
            getattr(CONFIG, "scrape_page_size_param", ""))
        if self.posts_per_page != POSTS_PER_PAGE \
                and not self.page_size_param:
            self.log(
                f"SCRAPE_POSTS_PER_PAGE={self.posts_per_page} without "
                "SCRAPE_PAGE_SIZE_PARAM: Scratch serves "
                f"{POSTS_PER_PAGE}/page, pages would be skipped; "
                "using 20 (probe first, see probe_posts_per_page)")
            self.posts_per_page = POSTS_PER_PAGE
        self.http_connections = max(1, min(
            int(getattr(CONFIG, "scrape_http_connections", 64) or 64),
            512))
        self.prefetch_pages = max(0, int(
            getattr(CONFIG, "scrape_prefetch_pages", 512) or 0))
        self.fetcher = Fetcher(
            initial_rps, CONFIG.user_agent,
            limiter=RateLimiter(initial_rps, state=self._limiter_state),
            max_connections=self.http_connections)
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
            else getattr(CONFIG, "scrape_queue_size", 256), 1024))
        if self.multiprocess and queue_size is None:
            # Size the write queue to the pool so the coordinator
            # rarely waits for writer room (fetchers never gate on
            # queue depth; see _prefetch_gate_open).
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
                CONFIG, "scrape_cpu_fraction", 0.7),
            "cpu_fraction_after_backfill": getattr(
                CONFIG, "scrape_cpu_fraction_after_backfill", 0.3),
            "scrape_queue_size": self.queue_size,
            "scrape_write_concurrency": self.write_concurrency,
            "scrape_processes": self.process_workers,
            "scrape_threads_per_process": self.threads_per_process,
            "scrape_multiprocess": self.multiprocess,
            "scrape_fetch_threads": (
                self.process_workers * self.threads_per_process
                if self.multiprocess else self.workers),
            "posts_per_page": self.posts_per_page,
            "page_size_param": self.page_size_param,
            "prefetch_pages": self.prefetch_pages,
            "active_mode": self._active_mode,
            "include_bbcode": self._active_mode != "backfill",
            "http": self.fetcher.stats(),
        }

    def status(self) -> dict:
        """Full live status for the scraper UI (admin parity)."""
        return {
            **self.cpu_status(),
            "mode": self._active_mode,
            "stopped": self._stop.is_set(),
            "run_stats": {"pages": self.stats.pages,
                          "topics": self.stats.topics,
                          "posts": self.stats.posts,
                          "errors": self.stats.errors,
                          "notes": list(self.stats.notes)[-20:]},
            "write_queue_depth": self.write_queue_depth,
            "workers": self.workers,
            "pool": ({"alive": self._pool.alive_count(),
                      "processes": self._pool.processes,
                      "respawns": self._pool._respawns,
                      "deaths": self._pool.deaths}
                     if self._pool is not None else None),
            "proxies": self.fetcher.proxies.stats(),
            "rps": self.fetcher.limiter.rps,
            "rps_measured": self.fetcher.limiter.measured_rps(10.0),
            "rps_measured_60s": self.fetcher.limiter.measured_rps(60.0),
            "rps_total_requests": self.fetcher.limiter.total_grants,
        }

    def apply_config(self, cfg: dict) -> dict:
        """Live-edit what can change mid-run; report the rest pending.

        Live: rps (shared limiter, wakes all processes), workers,
        threads/process capacity, queue size, proxies (main process;
        mp workers pick proxies up on restart), write concurrency
        (next pipeline). Pending restart: processes / cpu_fraction.
        """
        applied, pending = {}, {}
        if cfg.get("rps") is not None:
            applied["rps"] = self.fetcher.limiter.set_rps(
                float(cfg["rps"]))
        if cfg.get("workers") is not None:
            self.workers = max(1, min(int(cfg["workers"]), 128))
            applied["workers"] = self.workers
        if cfg.get("threads_per_process") is not None:
            self.threads_per_process = max(
                1, min(int(cfg["threads_per_process"]), 64))
            applied["threads_per_process"] = self.threads_per_process
        if cfg.get("queue_size") is not None:
            self.queue_size = max(1, min(int(cfg["queue_size"]), 1024))
            applied["queue_size"] = self.queue_size
        if cfg.get("write_concurrency") is not None:
            self.write_concurrency = max(
                1, min(int(cfg["write_concurrency"]), 32))
            applied["write_concurrency"] = self.write_concurrency
        if cfg.get("http_connections") is not None:
            self.http_connections = max(
                1, min(int(cfg["http_connections"]), 512))
            self.fetcher.max_connections = self.http_connections
            applied["http_connections"] = self.http_connections
        if cfg.get("prefetch_pages") is not None:
            self.prefetch_pages = max(0, int(cfg["prefetch_pages"]))
            applied["prefetch_pages"] = self.prefetch_pages
        if "proxy_urls" in cfg or "public_proxies" in cfg:
            stats = self.fetcher.set_proxies(
                cfg.get("proxy_urls"), cfg.get("public_proxies"))
            applied["proxies"] = {
                "configured": stats["configured"],
                "public_enabled": stats["public_enabled"]}
            if self.multiprocess:
                pending["proxies_mp_workers"] = "restart to apply in workers"
        for key in ("processes", "cpu_fraction",
                    "cpu_fraction_after_backfill"):
            if cfg.get(key) is not None:
                pending[key] = cfg[key]
        return {"applied": applied, "pending_restart": pending}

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

    # -- bounded parallel fetch+parse + prefetch pipeline -------------
    def _effective_workers(self) -> int:
        # Mostly network-waiting threads: even on 0.1 CPU, 32-64
        # threads are needed to feed 50 req/s at page latency.
        cap = 64 if self.cpu_cores < 2 else 128
        return max(1, min(cap, max(
            self.workers, math.ceil(self.fetcher.limiter.rps * 1.2) + 2)))

    def _job_capacity(self) -> int:
        if self.multiprocess:
            return self.process_workers * (self.threads_per_process + 2)
        return self._effective_workers() * 2

    def _prefetch_gate_open(self) -> bool:
        """Byte-cap backpressure for submitting new prefetch jobs.

        Pauses submission ONLY when the DB write buffer nears its
        100MB byte cap (90% threshold; flush worker drains it
        independently). A full write queue or any row count never
        gates fetchers. Inflight results are still collected.
        """
        try:
            approx = self.db.buffer_approx_bytes()
            cap = getattr(self.db, "buffer_max_bytes", 0) or 0
            if cap and approx >= cap * 0.9:
                # Cap flush alone stops just under 100MB, which
                # would leave this gate shut until the timer; ask
                # for a full async drain (throttled) instead.
                now = time.monotonic()
                if now - getattr(self, "_gate_flush_at", 0) > 30:
                    self._gate_flush_at = now
                    request = getattr(
                        self.db, "request_flush_async", None)
                    if request is not None:
                        request("prefetch-backpressure")
                return False
        except Exception:
            pass
        return True

    def _parallel_jobs(self, items, kind: str, payload_fn):
        """Yield (item, result, error) as fetch+parse jobs complete.

        Prefetch pipeline: a producer thread pulls the inner
        fetch+parse generator and queues results in a bounded queue,
        so job submission/collection never stalls behind the
        consumer (write submission, checkpoint bookkeeping) -- fetch
        workers keep fetching next pages while current pages are
        parsed/written. The queue window (SCRAPE_PREFETCH_PAGES,
        default ~2x worker capacity) bounds parsed pages in RAM;
        submission additionally pauses at the write-buffer/write-
        queue backpressure gate. Items are pulled lazily, so huge
        topic/page ranges stay O(window) memory. After stop(), no
        new jobs start; in-flight ones drain.
        """
        inner = (self._parallel_mp(items, kind, payload_fn)
                 if self.multiprocess
                 else self._parallel_threads(items, kind, payload_fn))
        window = self.prefetch_pages or min(
            self._job_capacity() * 2, 2048)
        results: queue.Queue = queue.Queue(maxsize=max(1, window))
        stop_producer = threading.Event()
        done = object()

        def producer():
            try:
                for entry in inner:
                    while not stop_producer.is_set():
                        try:
                            results.put(entry, timeout=0.1)
                            break
                        except queue.Full:
                            continue
                    if stop_producer.is_set():
                        break
            except BaseException as exc:  # catastrophic inner failure
                if not stop_producer.is_set():
                    results.put((done, None, exc))
            finally:
                close = getattr(inner, "close", None)
                if close is not None:
                    try:
                        close()
                    except Exception:
                        pass
                results.put(done)

        thread = threading.Thread(
            target=producer, name="scrape-prefetch", daemon=True)
        thread.start()
        try:
            while True:
                entry = results.get()
                if entry is done:
                    break
                item, result, error = entry
                if item is done:  # producer-side catastrophic failure
                    raise error
                yield item, result, error
        finally:
            stop_producer.set()

    def _parallel_threads(self, items, kind: str, payload_fn):
        iterator = iter(items)
        # Fetch latency (~0.5-1s/page) is the bottleneck, not the
        # limiter: size threads for the configured rate so measured
        # reaches configured. Cap protects a <2-core box's website.
        effective_workers = self._effective_workers()
        max_inflight = max(1, effective_workers * 2)
        inflight: dict[concurrent.futures.Future, object] = {}
        exhausted = False
        with concurrent.futures.ThreadPoolExecutor(
                max_workers=effective_workers,
                thread_name_prefix="scrape-fetch") as pool:
            while inflight or not exhausted:
                while not exhausted and not self._stop.is_set() \
                        and len(inflight) < max_inflight:
                    if not self._prefetch_gate_open():
                        if inflight:
                            break  # collect inflight, submit later
                        time.sleep(0.05)  # wait for buffer/queue drain
                        continue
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
            prepare_multiprocessing()
            self._pool = _MpFetchPool(
                self.process_workers, self.threads_per_process,
                self._limiter_state, CONFIG.user_agent, log=self.log,
                http_connections=self.http_connections)
            try:
                self._pool.start()
                healthy = self._pool.wait_healthy(
                    float(os.environ.get("SCRAPE_MP_PREFLIGHT_SECONDS",
                                         "1.0") or 0))
            except Exception as exc:
                healthy = False
                self.log(f"worker processes failed to start: {exc}")
            if not healthy:
                # Single-process thread fallback instead of a crash /
                # respawn loop (frozen binary helper-argv deaths).
                self.log("worker processes unavailable, falling back "
                         "to single-process fetch threads")
                try:
                    self._pool.close()
                except Exception:
                    pass
                self._pool = None
                self.multiprocess = False
                self.process_workers = 1
                yield from self._parallel_threads(items, kind, payload_fn)
                return
        pool = self._pool
        iterator = iter(items)
        inflight: dict[int, tuple[object, float]] = {}
        exhausted = False
        while inflight or not exhausted:
            while not exhausted and not self._stop.is_set() \
                    and len(inflight) < pool.capacity:
                if not self._prefetch_gate_open():
                    if inflight:
                        break  # collect inflight, submit later
                    time.sleep(0.05)  # wait for buffer/queue drain
                    continue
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
                self.log("all worker processes died, falling back to "
                         "single-process fetch threads")
                remaining = [item for item, _sent in inflight.values()]
                inflight.clear()
                self.multiprocess = False
                self.process_workers = 1
                self._pool = None
                try:
                    pool.close()
                except Exception:
                    pass
                import itertools as _it
                yield from self._parallel_threads(
                    _it.chain(remaining, iterator), kind, payload_fn)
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

    def _posts_payload(self, topic_id, category_id, page: int) -> dict:
        return {"topic_id": topic_id, "category_id": category_id,
                "page": page, "per_page": self.posts_per_page,
                "page_size_param": self.page_size_param,
                # Backfill: text only, no BBCode conversion.
                "include_bbcode": self._active_mode != "backfill"}

    def _fetch_topic_page(self, topic: dict, page: int) -> list[dict]:
        html = self.fetcher.get(topic_page_path(
            topic["id"], page, self.posts_per_page,
            self.page_size_param))
        self.stats.inc(pages=1)
        return parser.parse_posts(
            html, topic["id"], topic.get("category_id", 0),
            page=page, per_page=self.posts_per_page,
            include_bbcode=self._active_mode != "backfill")

    def probe_posts_per_page(self, topic_id: int,
                             expected_posts: int,
                             candidates=_PAGE_SIZE_CANDIDATES,
                             size: int = 100) -> dict:
        """Verify whether any page-size parameter actually works.

        Fetches page 1 of a topic with >20 posts once per candidate
        parameter (through the rate limiter) and reports a parameter
        only if the page really returns more than 20 posts. Never
        adopts anything itself: raising SCRAPE_POSTS_PER_PAGE also
        invalidates existing topic_page cursors (20-per-page units),
        so that stays a deliberate operator decision.
        """
        results = {}
        if expected_posts <= POSTS_PER_PAGE:
            return {"supported": None, "results": results,
                    "note": "topic too small to prove a larger page"}
        for param in candidates:
            param = _valid_page_size_param(param)
            if not param:
                continue
            try:
                html = self.fetcher.get(topic_page_path(
                    topic_id, 1, size, param))
                count = len(parser.parse_posts(html, topic_id, 0))
            except Exception as exc:
                results[param] = f"error: {exc}"
                continue
            results[param] = count
            if count > POSTS_PER_PAGE:
                return {"supported": param, "posts_returned": count,
                        "results": results}
        return {"supported": None, "results": results,
                "note": f"no parameter beat {POSTS_PER_PAGE} posts/page"}

    def _store_posts(self, posts: list[dict], topic: dict) -> None:
        """Buffer one page of posts for the next DB flush.

        Backfill: body_text only (BBCode stripped defensively even
        if a parser double produced it) and NO latest-cache insert
        -- old posts would only churn/evict the newest window.
        Latest/reindex: cache recent posts immediately so the UI
        shows them before the flush (old posts outside the cache
        window are skipped by the cache)."""
        if not posts:
            return
        backfill = self._active_mode == "backfill"
        if backfill:
            for post in posts:
                post["body_bbcode"] = ""
        self.db.upsert_posts(posts)
        self.stats.inc(posts=len(posts))
        if self.cache is not None and not backfill:
            category_name = self._category_names.get(
                topic.get("category_id", 0), "")
            for post in posts:
                post.setdefault("topic_title", topic.get("title", ""))
                post.setdefault("category_name", category_name)
            try:
                self.cache.add(posts, recent_only=True)
            except TypeError:
                self.cache.add(posts)  # older cache doubles

    def scrape_topic_page(self, topic: dict, page: int) -> list[dict]:
        """Fetch one page of a topic's posts and store them (batch write)."""
        posts = self._fetch_topic_page(topic, page)
        self._store_posts(posts, topic)
        return posts

    def _topic_pages(self, topic: dict) -> int:
        total = int(topic.get("replies", 0)) + 1
        return max(1, math.ceil(total / self.posts_per_page))

    def scrape_topic_latest(self, topic: dict) -> None:
        """Newest posts of a topic: last page (plus first page if new)."""
        self._active_mode = "latest"
        last_page = self._topic_pages(topic)
        pages = [last_page]
        if last_page > 1 and topic["id"] not in \
                self.db.topics_with_posts([topic["id"]]):
            pages.insert(0, 1)  # first page holds the OP
        with self._writes():
            pending = []
            for _item, posts, error in self._parallel_jobs(
                    pages, "posts",
                    lambda page: self._posts_payload(
                        topic["id"], topic.get("category_id", 0),
                        page)):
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
                lambda job: self._posts_payload(
                    job[0]["topic"]["id"],
                    job[0]["topic"].get("category_id", 0), job[1])):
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
        self._active_mode = "backfill"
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
        self._active_mode = record_mode or "latest"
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
                    lambda job: self._posts_payload(
                        job[0]["id"], job[0].get("category_id", 0),
                        job[1])):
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

        Category list pages are fetched in parallel windows
        (16 pages at once through the shared rate limiter), the
        window's topics are checked against cursors/index state
        in ONE bulk query each, and their posts are scraped
        immediately after each window -- post fetching interleaves
        with enumeration instead of waiting for a whole category
        (cat 7 enumeration at ~0.3 pages/s with 0 posts/s was the
        stall: one list page + two Turso round-trips at a time).
        The category cursor advances over contiguous complete
        pages only; an incomplete page holds the cursor there for
        retry while later topics keep their own done cursors.
        """
        self._active_mode = "backfill"
        started = utcnow()
        self.stats = ScrapeStats()
        categories = self.scrape_categories()
        if category_ids:
            categories = [c for c in categories if c["id"] in category_ids]
        category_cursors = self.db.get_states(
            [f"category_page:{c['id']}" for c in categories])
        window_size = 4  # small: cursor/checkpoints land often; 32-page windows looped on restart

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
                known_max: int | None = None

                while not self._stop.is_set():
                    if max_category_pages is not None \
                            and pages_done >= max_category_pages:
                        break
                    span = window_size
                    if max_category_pages is not None:
                        span = min(span,
                                   max_category_pages - pages_done)
                    if known_max is not None:
                        span = min(span, known_max - page + 1)
                    if span <= 0:
                        self.db.set_state(key, "done")
                        break
                    window_pages = list(range(page, page + span))

                    def fetch_list(p: int):
                        try:
                            html = self.fetcher.get(
                                f"/discuss/{category['id']}/?page={p}")
                            self.stats.inc(pages=1)
                            return p, html, None
                        except BaseException as exc:  # noqa: BLE001
                            return p, None, exc

                    if len(window_pages) == 1:
                        results = [fetch_list(window_pages[0])]
                    else:
                        with concurrent.futures.ThreadPoolExecutor(
                                max_workers=min(
                                    len(window_pages),
                                    max(4, self.workers)),
                                thread_name_prefix="list-window") as pool:
                            results = list(pool.map(
                                fetch_list, window_pages))
                    results.sort(key=lambda r: r[0])

                    # Truncate at end-of-category / first fetch error;
                    # pages before it still scrape (interleaved).
                    page_topics: list[tuple[int, list[dict]]] = []
                    reached_end = False
                    fetch_error = None
                    for p, html, exc in results:
                        if exc is not None:
                            if isinstance(exc, urllib.error.HTTPError) \
                                    and exc.code == 404:
                                reached_end = True
                            else:
                                fetch_error = exc
                            break
                        max_page = parser.max_page(html)
                        if max_page:
                            known_max = max_page
                            if p > max_page:
                                reached_end = True
                                break
                        topics = parser.dedupe_rows(
                            parser.parse_topic_list(
                                html, category["id"]))
                        if not topics:
                            reached_end = True
                            break
                        page_topics.append((p, topics))
                        if known_max is not None and p >= known_max:
                            reached_end = True
                            break
                    if not page_topics:
                        if reached_end:
                            self.db.set_state(key, "done")
                        elif fetch_error is not None:
                            self.stats.inc(errors=1)
                            self.log(
                                f"backfill category {category['id']} "
                                f"page {page} fetch error, cursor held: "
                                f"{fetch_error}")
                        break

                    all_topics: list[dict] = []
                    seen_topic_ids: set = set()
                    topic_pages: dict[int, list[int]] = {}
                    for p, topics in page_topics:
                        for topic in topics:
                            topic_pages.setdefault(
                                topic["id"], []).append(p)
                            if topic["id"] not in seen_topic_ids:
                                seen_topic_ids.add(topic["id"])
                                all_topics.append(topic)
                    if hasattr(self.db, "note_topic_activity"):
                        self.db.note_topic_activity(len(all_topics))
                    topic_write = self._submit_write(
                        lambda topics=all_topics: (
                            self.db.upsert_topics(topics),
                            self.stats.inc(topics=len(topics))))
                    try:
                        cursors = self.db.get_states(
                            [f"topic_page:{t['id']}"
                             for t in all_topics])
                    except Exception:
                        cursors = {}
                    # Index-state check only for topics with NO
                    # cursor (lost checkpoint): numeric-cursor
                    # topics resume from cursor, done topics skip.
                    # Checking every pending topic scanned all
                    # their posts in Turso per window and kept
                    # enumeration at ~1 req/s.
                    pending_topics = [
                        t for t in all_topics
                        if f"topic_page:{t['id']}" not in cursors]
                    try:
                        if pending_topics:
                            indexed, full_pages = \
                                self.db.topic_index_state(
                                    [t["id"] for t in pending_topics],
                                    per_page=self.posts_per_page)
                        else:
                            indexed, full_pages = {}, {}
                    except Exception:
                        indexed = {}
                        full_pages = {}
                    states = []
                    skipped_done: set = set()
                    for topic in all_topics:
                        raw_cursor = cursors.get(
                            f"topic_page:{topic['id']}", "1")
                        if raw_cursor == "done":
                            skipped_done.add(topic["id"])
                            continue
                        expected = int(topic.get("replies", 0)) + 1
                        if expected > 1 and indexed.get(
                                topic["id"], 0) >= expected:
                            self.db.set_state(
                                f"topic_page:{topic['id']}", "done")
                            skipped_done.add(topic["id"])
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
                    # Interleave: scrape this window's posts now,
                    # before enumerating the next window/category.
                    self._scrape_topics_parallel(states)
                    topic_write.result()
                    # Persist cursors/posts promptly: restart must
                    # not re-enumerate this window for hours.
                    try:
                        self.db.request_flush_async(reason="window")
                    except Exception:
                        pass

                    done_topic_ids = skipped_done | {
                        s["topic"]["id"] for s in states if s["done"]}
                    first_incomplete = None
                    for p, topics in page_topics:
                        if any(t["id"] not in done_topic_ids
                               for t in topics):
                            first_incomplete = p
                            break
                    pages_done += len(page_topics)
                    last_page = page_topics[-1][0]
                    if first_incomplete is not None:
                        self.db.set_state(key, str(first_incomplete))
                        self.log(
                            f"backfill category {category['id']} "
                            f"({category['name']}) pages "
                            f"{page}-{last_page}: incomplete at page "
                            f"{first_incomplete}, cursor held there; "
                            f"posts so far {self.stats.posts}")
                        break
                    if fetch_error is not None:
                        self.db.set_state(key, str(last_page + 1))
                        self.stats.inc(errors=1)
                        self.log(
                            f"backfill category {category['id']} "
                            f"page {last_page + 1} fetch error, "
                            f"cursor held: {fetch_error}")
                        break
                    if reached_end:
                        self.db.set_state(key, "done")
                        self.log(
                            f"backfill category {category['id']} "
                            f"({category['name']}) done at page "
                            f"{last_page}; posts so far "
                            f"{self.stats.posts}")
                        break
                    page = last_page + 1
                    self.db.set_state(key, str(page))
                    self.log(
                        f"backfill category {category['id']} "
                        f"({category['name']}) pages done to "
                        f"{last_page}; posts so far {self.stats.posts}")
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
