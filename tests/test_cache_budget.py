"""Byte-budget latest-posts cache: 100 MB cap, NO post-count cap."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index.cache import MB, LatestPostsCache


def post(pid, body="x" * 100, created=None):
    return {"id": pid, "author": "a", "body_text": body,
            "body_bbcode": body, "topic_title": "t",
            "created_at": created or f"2026-01-{(pid % 28) + 1:02d} "
                                     f"{pid // 3600:02d}:{(pid // 60) % 60:02d}:{pid % 60:02d}"}


class TestCacheBudget(unittest.TestCase):
    def test_no_count_cap_many_small_posts(self):
        cache = LatestPostsCache(max_bytes=100 * MB, body_chars=2_000)
        posts = [post(i, body="hi") for i in range(50_000, 0, -1)]
        cache.refresh(posts)
        # Far beyond the old count cap: everything fits in 100 MB.
        self.assertEqual(len(cache), 50_000)
        self.assertLessEqual(cache.approx_bytes(), 100 * MB)

    def test_evicts_oldest_over_byte_budget(self):
        # ~1.2 KB charged per post -> budget holds only a few.
        cache = LatestPostsCache(max_bytes=5_000, body_chars=2_000)
        cache.refresh([post(i) for i in range(20, 0, -1)])
        self.assertLessEqual(cache.approx_bytes(), 5_000)
        ids = [p["id"] for p in cache.latest(100)]
        self.assertEqual(ids, sorted(ids, reverse=True))
        self.assertIn(20, ids)       # newest kept
        self.assertNotIn(1, ids)     # oldest evicted

    def test_add_evicts_oldest_and_reports_retained(self):
        cache = LatestPostsCache(max_bytes=5_000, body_chars=2_000)
        cache.refresh([post(i) for i in range(4, 0, -1)])
        retained = cache.add([post(99, created="2027-01-01 00:00:00")])
        self.assertEqual(retained, 1)
        self.assertEqual(cache.latest(1)[0]["id"], 99)
        self.assertLessEqual(cache.approx_bytes(), 5_000)
        # An ancient post offered to a full cache is evicted at once.
        retained = cache.add([post(1, created="2013-01-01 00:00:00")])
        self.assertEqual(retained, 0)
        self.assertIsNone(cache.get_post(1))

    def test_replace_existing_updates_bytes(self):
        cache = LatestPostsCache(max_bytes=100 * MB, body_chars=2_000)
        cache.refresh([post(1, body="a" * 10)])
        before = cache.approx_bytes()
        cache.add([post(1, body="a" * 500)])
        self.assertEqual(len(cache), 1)
        self.assertGreater(cache.approx_bytes(), before)

    def test_stats_show_mb_and_budget(self):
        cache = LatestPostsCache(max_bytes=100 * MB, body_chars=2_000)
        cache.refresh([post(1), post(2)])
        stats = cache.stats()
        self.assertEqual(stats["cached_posts"], 2)
        self.assertEqual(stats["cache_budget_mb"], 100.0)
        self.assertGreater(stats["cache_mb"], 0)
        self.assertNotIn("cache_capacity", stats)

    def test_config_cache_mb_env(self):
        import importlib
        import forum_index.config as config
        old = os.environ.get("CACHE_MB")
        try:
            os.environ["CACHE_MB"] = "100"
            importlib.reload(config)
            self.assertEqual(config.CONFIG.cache_max_bytes, 100_000_000)
            os.environ["CACHE_MB"] = "99999"  # clamped for 512 MB tier
            importlib.reload(config)
            self.assertEqual(config.CONFIG.cache_mb, 256.0)
        finally:
            if old is None:
                os.environ.pop("CACHE_MB", None)
            else:
                os.environ["CACHE_MB"] = old
            importlib.reload(config)


if __name__ == "__main__":
    unittest.main()
