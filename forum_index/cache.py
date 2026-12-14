"""In-memory cache of the latest posts, limited only by a byte budget.

There is NO post-count cap: as many of the newest posts as fit inside
``max_bytes`` (default 100 MB, env ``CACHE_MB``) are kept, and the
oldest are evicted first when the budget is exceeded.

RAM safety on Render free (512 MB total): the 100 MB budget is an
*estimated* footprint — every cached post is charged its UTF-8 string
bytes plus a generous per-post overhead allowance for the Python dict /
list / int objects, so the real RSS stays close to the budget. Bodies
are also truncated in the cache (default 2,000 chars per body field);
full text always remains in the database (Turso/SQLite). The write
buffer (<=100 MB) plus this cache (100 MB) plus the interpreter leave
comfortable headroom in 512 MB.
"""
from __future__ import annotations

import bisect
import os
import threading
import time

from . import cpp_hot
from .searching import matches_query

MB = 1_000_000
DEFAULT_CACHE_MB = 100
# Per-post allowance for dict/list/int/str object overhead beyond the
# raw UTF-8 payload, so the byte budget tracks real memory use.
_POST_OVERHEAD_BYTES = 1_024


class LatestPostsCache:
    def __init__(self, max_bytes: int = DEFAULT_CACHE_MB * MB,
                 body_chars: int = 2_000):
        self.max_bytes = max(1, int(max_bytes))
        self.body_chars = body_chars
        self._lock = threading.Lock()
        self._posts: dict[int, dict] = {}
        self._sizes: dict[int, int] = {}
        # (created_at, id) ascending — oldest first, newest last.
        self._keys: list[tuple[str, int]] = []
        self._bytes = 0
        self.refreshed_at = ""
        # Optional C++ index (dedupe/sizing/sorted insert/eviction);
        # post dicts stay in Python either way. None = Python index.
        self._cpp = None
        self._cpp_retry_after = 0.0
        self._cpp_disabled = os.environ.get(
            "FORUM_HOT", "").strip().lower() in (
                "0", "false", "no", "off")
        try:
            self._cpp = cpp_hot.CppCacheIndex(self.max_bytes,
                                              self.body_chars)
        except Exception:
            self._cpp = None

    # -- sizing ------------------------------------------------------
    def _trim(self, post: dict) -> dict:
        trimmed = dict(post)
        for field in ("body_text", "body_bbcode"):
            body = trimmed.get(field) or ""
            if len(body) > self.body_chars:
                trimmed[field] = body[: self.body_chars]
                trimmed["truncated"] = True
        return trimmed

    @staticmethod
    def estimate_bytes(post: dict) -> int:
        total = _POST_OVERHEAD_BYTES
        for value in post.values():
            if isinstance(value, str):
                total += len(value.encode("utf-8", "ignore"))
            elif value is not None:
                total += 32
        return total

    # -- internals (lock held) ---------------------------------------
    def _key(self, post: dict) -> tuple[str, int]:
        return (post.get("created_at") or "", int(post["id"]))

    def _insert_locked(self, post: dict) -> None:
        pid = int(post["id"])
        old = self._posts.get(pid)
        if old is not None:
            self._bytes -= self._sizes.pop(pid, 0)
            old_key = self._key(old)
            idx = bisect.bisect_left(self._keys, old_key)
            if idx < len(self._keys) and self._keys[idx] == old_key:
                del self._keys[idx]
        trimmed = self._trim(post)
        size = self.estimate_bytes(trimmed)
        self._posts[pid] = trimmed
        self._sizes[pid] = size
        self._bytes += size
        bisect.insort(self._keys, self._key(trimmed))

    def _evict_locked(self) -> None:
        """Evict oldest posts until inside the byte budget."""
        # Batch: find the eviction count first, slice-delete once
        # (pop(0) per post is an O(n) memmove each).
        evict = 0
        total = self._bytes
        while total > self.max_bytes and len(self._keys) - evict > 1:
            total -= self._sizes.get(self._keys[evict][1], 0)
            evict += 1
        if evict:
            for _created, pid in self._keys[:evict]:
                self._posts.pop(pid, None)
                self._sizes.pop(pid, None)
            del self._keys[:evict]
            self._bytes = total

    # -- C++ index plumbing -------------------------------------------
    def _disable_cpp_locked(self) -> None:
        """Fall back to the Python index, rebuilt from stored posts."""
        self._cpp_disabled = True
        if self._cpp is not None:
            self._cpp.close()
            self._cpp = None
        self._sizes = {pid: self.estimate_bytes(post)
                       for pid, post in self._posts.items()}
        self._keys = sorted(self._key(post)
                             for post in self._posts.values())
        self._bytes = sum(self._sizes.values())

    def _maybe_upgrade_cpp_locked(self) -> None:
        """Pick up the C++ index if the library appeared after
        construction (startup background build / Render build).
        Previously the cache was created before the build finished
        and stayed on the Python index forever (cache_index:
        python in prod). Throttled; failure keeps Python."""
        if self._cpp is not None or self._cpp_disabled:
            return
        now = time.monotonic()
        if now < self._cpp_retry_after:
            return
        self._cpp_retry_after = now + 10
        if not cpp_hot.available():
            return
        try:
            cpp = cpp_hot.CppCacheIndex(self.max_bytes,
                                        self.body_chars)
        except Exception:
            return
        posts = [self._posts[pid] for _c, pid in
                 reversed(self._keys) if pid in self._posts]
        result = cpp.refresh(posts) if posts else {"inserted": []}
        if result is None:
            cpp.close()
            return
        keep = {int(posts[i]["id"]) for i in result["inserted"]}
        self._posts = {pid: post for pid, post in self._posts.items()
                       if pid in keep}
        self._cpp = cpp

    def _cpp_stats_locked(self) -> dict | None:
        if self._cpp is None:
            return None
        stats = self._cpp.stats()
        if stats is None:
            self._disable_cpp_locked()
        return stats

    # -- public API ----------------------------------------------------
    # -- public API ----------------------------------------------------
    def refresh(self, posts: list[dict], refreshed_at: str = "") -> int:
        """Replace contents with the newest posts (already sorted desc).

        Posts are taken newest-first until the byte budget fills; the
        rest (older) are not cached. No count limit.
        """
        with self._lock:
            self._maybe_upgrade_cpp_locked()
            if self._cpp is not None:
                result = self._cpp.refresh(posts)
                if result is not None:
                    self._posts = {
                        int(posts[i]["id"]): self._trim(posts[i])
                        for i in result["inserted"]}
                    self.refreshed_at = refreshed_at
                    return len(self._posts)
                self._disable_cpp_locked()
            self._posts.clear()
            self._sizes.clear()
            self._keys.clear()
            self._bytes = 0
            for post in posts:
                trimmed = self._trim(post)
                size = self.estimate_bytes(trimmed)
                if self._bytes + size > self.max_bytes and self._posts:
                    break
                pid = int(post["id"])
                if pid in self._posts:
                    continue
                self._posts[pid] = trimmed
                self._sizes[pid] = size
                self._bytes += size
                self._keys.append(self._key(trimmed))
            self._keys.sort()  # once, not insort-per-post O(n^2)
            self.refreshed_at = refreshed_at
            return len(self._posts)

    def adopt(self, other: "LatestPostsCache",
              refreshed_at: str = "") -> int:
        """Atomically swap in contents built in another cache instance."""
        with other._lock:
            posts = other._posts
            other_cpp, other._cpp = other._cpp, None
            sizes, keys, total = other._sizes, other._keys, other._bytes
            if other_cpp is not None:
                # Leave `other` usable on the Python index.
                other._disable_cpp_locked()
        with self._lock:
            old_cpp, self._cpp = self._cpp, other_cpp
            if old_cpp is not None:
                old_cpp.close()
            self._posts = posts
            if self._cpp is None:
                # Python index: adopt the other's if it maintained one,
                # else rebuild from the stored posts.
                if sizes:
                    self._sizes, self._keys, self._bytes = sizes, keys, total
                else:
                    self._disable_cpp_locked()
            self.refreshed_at = refreshed_at
            return len(self._posts)

    def add(self, posts: list[dict],
            recent_only: bool = False) -> int:
        """Merge freshly scraped posts; evict oldest over budget.

        Returns how many of the given posts are still cached after
        eviction (0 means everything offered was older than what fits).

        recent_only=True (scraper latest/reindex): when the cache is
        near its byte budget, posts older than the oldest cached
        post (outside the newest window) are skipped entirely --
        no insert/evict churn for old OPs/backfill-era posts.
        Updates to already-cached posts still apply. Backfill does
        not call add() at all (see scraper._store_posts).
        """
        if not posts:
            return 0
        with self._lock:
            if recent_only and self._posts:
                approx = self._bytes
                if self._cpp is not None:
                    stats = self._cpp_stats_locked()
                    approx = int(stats["bytes"]) if stats else approx
                if approx >= self.max_bytes * 0.9:
                    oldest = None
                    if self._cpp is not None:
                        ids = self._cpp.latest_ids(
                            1, max(0, len(self._posts) - 1))
                        if ids and ids[0] in self._posts:
                            oldest = self._key(self._posts[ids[0]])
                    if oldest is None and self._keys:
                        oldest = self._keys[0]
                    if oldest is None:
                        oldest = min(self._key(post)
                                     for post in self._posts.values())
                    posts = [post for post in posts
                             if int(post["id"]) in self._posts
                             or self._key(post) > oldest]
                    if not posts:
                        return 0
            self._maybe_upgrade_cpp_locked()
            if self._cpp is not None:
                result = self._cpp.add(posts)
                if result is not None:
                    for i in result["inserted"]:
                        self._posts[int(posts[i]["id"])] = \
                            self._trim(posts[i])
                    for pid in result["evicted"]:
                        self._posts.pop(int(pid), None)
                    return int(result["retained"])
                self._disable_cpp_locked()
            oldest = self._keys[0] if self._keys else None
            for post in posts:
                # Backfill scrapes mostly OLD posts: when the cache is
                # full they would be evicted immediately, but inserting
                # each one still memmoves the 60k-entry sorted key list
                # under the lock, stalling writers at high scrape rates.
                # Skip anything older than the oldest cached post
                # (updates to already-cached posts still apply).
                if oldest is not None and int(post["id"]) not in self._posts \
                        and self._key(post) <= oldest \
                        and self._bytes + self.estimate_bytes(
                            self._trim(post)) > self.max_bytes:
                    continue
                self._insert_locked(post)
            self._evict_locked()
            return sum(1 for p in posts if int(p["id"]) in self._posts)

    def latest(self, limit: int = 50, offset: int = 0) -> list[dict]:
        with self._lock:
            if self._cpp is not None:
                ids = self._cpp.latest_ids(limit, offset)
                if ids is not None:
                    return [self._posts[pid] for pid in ids
                            if pid in self._posts]
                self._disable_cpp_locked()
            if offset >= len(self._keys):
                return []
            end = len(self._keys) - offset
            start = max(0, end - limit)
            return [self._posts[pid]
                    for _c, pid in reversed(self._keys[start:end])]

    def search(self, q: str = "", author: str = "", category_id: int = 0,
               limit: int = 50,
               stop_before_key: tuple | None = None) -> list[dict]:
        """Newest-first matches, same semantics as DB search
        (forum_index/searching.py: token-prefix across body_text,
        body_bbcode, author, topic title).

        ``stop_before_key`` is a (created_at, id) cutoff: scanning
        stops at the first post at/older than it. Callers merging
        with a full DB page pass that page's oldest key -- older
        cache matches cannot enter the merged page, so a byte-budget
        cache holding tens of thousands of posts is not walked in
        full for a common term."""
        q = (q or "").strip()
        out = []
        with self._lock:
            posts = self._posts
            snapshot = None
            if self._cpp is not None:
                ids = self._cpp.ordered_ids(stop_before_key)
                if ids is not None:
                    snapshot = [posts[pid] for pid in ids
                                if pid in posts]
                else:
                    self._disable_cpp_locked()
            if snapshot is None:
                keys = self._keys
                if stop_before_key is not None:
                    keys = keys[bisect.bisect_right(keys,
                                                     stop_before_key):]
                snapshot = [posts[pid] for _c, pid in reversed(keys)
                            if pid in posts]
        for post in snapshot:
            if author and post.get("author") != author:
                continue
            if category_id and int(post.get("category_id") or 0) != category_id:
                continue
            if q and not matches_query(
                    q, post.get("body_text"), post.get("body_bbcode"),
                    post.get("author"), post.get("topic_title")):
                continue
            out.append(post)
            if len(out) >= limit:
                break
        return out

    def snapshot(self) -> list[dict]:
        """All cached posts (references; treat as read-only)."""
        with self._lock:
            return list(self._posts.values())

    def get_post(self, post_id: int) -> dict | None:
        with self._lock:
            post = self._posts.get(int(post_id))
            return dict(post) if post else None

    def posts_in_topic(self, topic_id: int, limit: int = 100,
                       offset: int = 0) -> list[dict]:
        with self._lock:
            posts = [p for p in self._posts.values()
                     if int(p.get("topic_id") or 0) == int(topic_id)]
        posts.sort(key=lambda p: (p.get("position") or 0, int(p["id"])))
        return posts[offset: offset + limit]

    def __len__(self) -> int:
        with self._lock:
            return len(self._posts)

    def approx_bytes(self) -> int:
        with self._lock:
            stats = self._cpp_stats_locked()
            return int(stats["bytes"]) if stats else self._bytes

    @property
    def budget_mb(self) -> float:
        return self.max_bytes / MB

    def stats(self) -> dict:
        with self._lock:
            self._maybe_upgrade_cpp_locked()
            cpp_stats = self._cpp_stats_locked()
            approx = (int(cpp_stats["bytes"]) if cpp_stats
                      else self._bytes)
            return {
                "cached_posts": len(self._posts),
                "cache_approx_bytes": approx,
                "cache_mb": round(approx / MB, 4),
                "cache_budget_bytes": self.max_bytes,
                "cache_budget_mb": round(self.max_bytes / MB, 2),
                "cache_refreshed_at": self.refreshed_at,
                "cache_index": "cpp" if self._cpp is not None else "python",
            }
