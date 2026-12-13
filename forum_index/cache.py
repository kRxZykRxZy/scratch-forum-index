"""In-memory cache of the latest N posts (default 10,000).

RAM safety on Render free (512 MB): bodies are truncated in the cache
(default 2,000 chars) so 10,000 posts cost roughly 20 MB worst case.
The full text always remains in the database (Turso/SQLite).
"""
from __future__ import annotations

import threading
from collections import OrderedDict


class LatestPostsCache:
    def __init__(self, capacity: int = 10_000, body_chars: int = 2_000):
        self.capacity = max(100, min(capacity, 10_000))
        self.body_chars = body_chars
        self._lock = threading.Lock()
        # id -> post dict, ordered newest first after a refresh.
        self._posts: "OrderedDict[int, dict]" = OrderedDict()
        self.refreshed_at = ""

    def _trim(self, post: dict) -> dict:
        trimmed = dict(post)
        for field in ("body_text", "body_bbcode"):
            body = trimmed.get(field) or ""
            if len(body) > self.body_chars:
                trimmed[field] = body[: self.body_chars]
                trimmed["truncated"] = True
        return trimmed

    def refresh(self, posts: list[dict], refreshed_at: str = "") -> int:
        """Replace cache contents with the newest posts (already sorted desc)."""
        with self._lock:
            self._posts.clear()
            for post in posts[: self.capacity]:
                self._posts[int(post["id"])] = self._trim(post)
            self.refreshed_at = refreshed_at
            return len(self._posts)

    def add(self, posts: list[dict]) -> None:
        """Merge freshly scraped posts, keeping the newest `capacity`."""
        if not posts:
            return
        with self._lock:
            for post in posts:
                pid = int(post["id"])
                if pid in self._posts:
                    del self._posts[pid]
                self._posts[pid] = self._trim(post)
            # Re-sort newest first and evict beyond capacity.
            ordered = sorted(
                self._posts.values(),
                key=lambda p: (p.get("created_at") or "", int(p["id"])),
                reverse=True,
            )[: self.capacity]
            self._posts = OrderedDict((int(p["id"]), p) for p in ordered)

    def latest(self, limit: int = 50, offset: int = 0) -> list[dict]:
        with self._lock:
            return list(self._posts.values())[offset: offset + limit]

    def search(self, q: str = "", author: str = "", category_id: int = 0,
               limit: int = 50) -> list[dict]:
        needle = q.lower()
        out = []
        with self._lock:
            posts = list(self._posts.values())
        for post in posts:
            if author and post.get("author") != author:
                continue
            if category_id and int(post.get("category_id") or 0) != category_id:
                continue
            if needle:
                haystack = (
                    (post.get("body_text") or "") + " " + (post.get("topic_title") or "")
                ).lower()
                if needle not in haystack:
                    continue
            out.append(post)
            if len(out) >= limit:
                break
        return out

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
            return sum(
                len((p.get("body_text") or "").encode())
                + len((p.get("body_bbcode") or "").encode()) + 200
                for p in self._posts.values()
            )
