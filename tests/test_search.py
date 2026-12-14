"""Search correctness + speed tests.

Regression: /api/search used to short-circuit on a full cache page
(cache matches >= limit meant the DB was never searched, hiding older
DB-only posts) and paginate offset>0 from the DB alone, so pages
could duplicate/skip posts. Search must always merge cache + write
buffer + entire DB, newest first. Token queries run on an FTS5
prefix index with a LIKE fallback (see forum_index/searching.py).
"""
import json
import os
import sys
import tempfile
import threading
import unittest
import urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index.cache import LatestPostsCache
from forum_index.config import Config
from forum_index.db import Database
from forum_index.searching import matches_query
from forum_index.web import App, serve


def make_db(tmp, flush_seconds=0):
    config = Config()
    config.counterapi_namespace = ""  # hermetic: no real CounterAPI pull
    config.turso_url = ""
    config.turso_token = ""
    config.database_path = os.path.join(tmp, "test.db")
    config.db_flush_seconds = flush_seconds
    db = Database(config)
    db.init_schema()
    return db


def post(pid, day=1, **extra):
    return {"id": pid, "topic_id": 100, "category_id": 7,
            "author": "alice", "body_text": f"common post {pid}",
            "body_bbcode": f"[b]common post {pid}[/b]",
            "created_at": f"2026-01-{day:02d} 00:00:{pid % 60:02d}",
            "position": pid, **extra}


class SearchTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = make_db(self.tmp.name)
        self.db.upsert_categories([
            {"id": 7, "name": "Help with Scripts"},
            {"id": 8, "name": "Show and Tell"}])
        self.db.upsert_topics([
            {"id": 100, "category_id": 7, "title": "Platformer help",
             "author": "alice", "last_post_at": "2026-01-02 00:00:00"},
            {"id": 200, "category_id": 8, "title": "My animation",
             "author": "bob", "last_post_at": "2026-01-03 00:00:00"}])
        self.cache = LatestPostsCache(max_bytes=100_000_000)
        self.app = App(self.db, self.cache)

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def ids(self, posts):
        return [p["id"] for p in posts]


class CacheMergeTests(SearchTestCase):
    def test_cache_full_common_term_still_returns_older_db_post(self):
        # 60 newer matching posts fill the cache; one older matching
        # post exists only in the DB. Page 1 (limit 50) is all cache,
        # but the older DB post must still be reachable -- the old
        # code never searched the DB once the cache filled a page,
        # and its DB-only offset page skipped this post entirely
        # when cache rows were not in the DB.
        newer = [post(1000 + i, day=2) for i in range(60)]
        self.db.upsert_posts(newer)
        self.cache.add([{**p, "topic_title": "Platformer help"}
                        for p in newer])
        older = post(1, day=1, body_text="common oldtimer",
                     body_bbcode="[b]common oldtimer[/b]")
        self.db.upsert_posts([older])  # DB only, not in cache

        page1 = self.app.search_posts(q="common", limit=50, offset=0)
        self.assertEqual(len(page1), 50)
        page2 = self.app.search_posts(q="common", limit=50, offset=50)
        self.assertEqual(len(page2), 11)
        self.assertIn(1, self.ids(page2))
        self.assertFalse(set(self.ids(page1)) & set(self.ids(page2)))
        # One big page also contains everything, newest first.
        everything = self.app.search_posts(q="common", limit=200)
        self.assertEqual(len(everything), 61)
        self.assertEqual(everything[-1]["id"], 1)

    def test_cache_only_posts_merge_and_paginate_without_gaps(self):
        # Mix: DB posts, cache-only posts (e.g. flush lost), and a
        # duplicate in both. Paging through must yield each exactly
        # once, in newest-first order.
        db_posts = [post(10 + i, day=1) for i in range(15)]
        self.db.upsert_posts(db_posts)
        cache_only = [post(100 + i, day=3) for i in range(7)]
        self.cache.add([{**p, "topic_title": "Platformer help"}
                        for p in cache_only + db_posts[:5]])
        expected = self.ids(sorted(
            db_posts + cache_only,
            key=lambda p: (p["created_at"], p["id"]), reverse=True))
        seen = []
        for offset in range(0, len(expected) + 5, 5):
            seen += self.ids(self.app.search_posts(
                q="common", limit=5, offset=offset))
        self.assertEqual(seen, expected)

    def test_buffered_post_found_before_flush(self):
        self.db.close()
        self.db = make_db(self.tmp.name, flush_seconds=60)
        self.app = App(self.db, self.cache)
        self.db.upsert_posts([post(42, body_text="buffered zeppelin",
                                   body_bbcode="")])
        self.assertEqual(
            self.ids(self.app.search_posts(q="zeppelin")), [42])
        self.db.flush_buffer()
        # After the flush the FTS trigger has indexed it.
        self.assertEqual(
            self.ids(self.db.search_posts(q="zeppelin")), [42])


class FtsTests(SearchTestCase):
    def setUp(self):
        super().setUp()
        self.db.upsert_posts([
            post(1, body_text="Add coyote time to your platformer",
                 body_bbcode="Add coyote time"),
            post(2, author="bob", topic_id=200, category_id=8,
                 body_text="watch my animation",
                 body_bbcode="[scratchblocks]move (10) steps"
                             "[/scratchblocks]"),
            post(3, author="griff_patch", body_text="hello there",
                 body_bbcode=""),
        ])

    def test_fts_available_and_prefix_matching(self):
        self.assertTrue(self.db._fts_available)
        self.assertTrue(self.db.stats()["search_fts"])
        # Partial word = prefix match. Both posts in topic 100 match
        # via its title "Platformer help", newest first.
        self.assertEqual(self.ids(self.db.search_posts(q="platfor")),
                         [3, 1])
        self.assertEqual(self.ids(self.db.search_posts(q="coyote")),
                         [1])
        # Mid-word substring no longer matches (documented change).
        self.assertEqual(self.db.search_posts(q="oyote"), [])

    def test_fts_covers_bbcode_author_and_topic_title(self):
        # BBCode-only token.
        self.assertEqual(
            self.ids(self.db.search_posts(q="scratchblocks")), [2])
        # Author token (underscore separates words).
        self.assertEqual(
            self.ids(self.db.search_posts(q="griff_patch")), [3])
        # Topic-title token finds posts in the topic.
        self.assertEqual(
            sorted(self.ids(self.db.search_posts(q="animation"))),
            [2])
        # Multi-token across fields: title word + body word.
        self.assertEqual(
            self.ids(self.db.search_posts(q="platformer coyote")),
            [1])

    def test_author_and_category_filters_with_fts(self):
        self.assertEqual(
            self.ids(self.db.search_posts(q="common", author="bob")),
            [])
        self.assertEqual(
            self.ids(self.db.search_posts(q="animation",
                                          author="bob")), [2])
        self.assertEqual(
            self.ids(self.db.search_posts(q="animation",
                                          author="alice")), [])
        self.assertEqual(
            self.ids(self.db.search_posts(q="animation",
                                          category_id=8)), [2])
        self.assertEqual(
            self.ids(self.db.search_posts(q="animation",
                                          category_id=7)), [])
        # Filter-only search (no query) still works.
        self.assertEqual(
            self.ids(self.db.search_posts(author="bob")), [2])

    def test_upsert_update_reindexes(self):
        # (Non-empty bbcode: an empty re-scrape preserves stored
        # BBCode by design, which would keep "coyote" matching.)
        self.db.upsert_posts([post(1, body_text="brandnewterm here",
                                   body_bbcode="brandnewterm here")])
        self.assertEqual(
            self.ids(self.db.search_posts(q="brandnewterm")), [1])
        self.assertEqual(self.db.search_posts(q="coyote"), [])
        # Topic title change reindexes the topic.
        self.db.upsert_topics([{"id": 200, "category_id": 8,
                                "title": "Zeppelin showcase",
                                "author": "bob"}])
        self.assertEqual(
            self.ids(self.db.search_posts(q="zeppelin")), [2])
        self.assertEqual(
            self.ids(self.db.search_topics(q="zeppelin")), [200])

    def test_backfill_existing_rows_on_init(self):
        # Simulate a pre-FTS database: drop index + triggers + marker,
        # then init_schema must rebuild and find the old rows.
        self.db._batch_direct(
            [(f"DROP TRIGGER IF EXISTS {name}", []) for name in (
                "posts_fts_ai", "posts_fts_ad", "posts_fts_au",
                "topics_fts_ai", "topics_fts_ad", "topics_fts_au")]
            + [("DROP TABLE IF EXISTS posts_fts", []),
               ("DROP TABLE IF EXISTS topics_fts", []),
               ("DELETE FROM scrape_state WHERE key='fts_backfill_v1'",
                [])])
        self.db._fts_available = None
        self.db.init_schema()
        self.assertTrue(self.db._fts_available)
        self.assertEqual(self.ids(self.db.search_posts(q="coyote")),
                         [1])
        # Idempotent: second init does not rebuild or break search.
        self.db.init_schema()
        self.assertEqual(self.ids(self.db.search_posts(q="coyote")),
                         [1])


class LikeFallbackTests(SearchTestCase):
    def setUp(self):
        super().setUp()
        self.db.upsert_posts([
            post(1, body_text="Add coyote time", body_bbcode=""),
            post(2, author="bob", topic_id=200, category_id=8,
                 body_text="watch my animation",
                 body_bbcode="[scratchblocks]x[/scratchblocks]"),
        ])

    def test_like_fallback_when_fts_disabled(self):
        self.db._fts_available = False
        self.assertEqual(self.ids(self.db.search_posts(q="coyote")),
                         [1])
        self.assertEqual(
            self.ids(self.db.search_posts(q="scratchblocks")), [2])
        self.assertEqual(
            self.ids(self.db.search_posts(q="animation",
                                          author="bob")), [2])
        self.assertEqual(
            self.ids(self.db.search_posts(q="animation",
                                          category_id=7)), [])
        self.assertEqual(
            self.ids(self.db.search_topics(q="animation")), [200])

    def test_missing_fts_tables_fall_back_and_disable(self):
        # FTS tables vanish (or never existed on this DB variant):
        # search must fall back to LIKE, not raise.
        self.db._batch_direct(
            [(f"DROP TRIGGER IF EXISTS {name}", []) for name in (
                "posts_fts_ai", "posts_fts_ad", "posts_fts_au",
                "topics_fts_ai", "topics_fts_ad", "topics_fts_au")]
            + [("DROP TABLE IF EXISTS posts_fts", []),
               ("DROP TABLE IF EXISTS topics_fts", [])])
        self.assertTrue(self.db._fts_available)
        self.assertEqual(self.ids(self.db.search_posts(q="coyote")),
                         [1])
        self.assertFalse(self.db._fts_available)

    def test_literal_substring_query(self):
        # Non-token queries keep exact substring semantics.
        self.assertEqual(
            self.ids(self.db.search_posts(q="[scratchblocks]")), [2])
        self.assertEqual(
            self.ids(self.app.search_posts(q="[scratchblocks]")), [2])


class SemanticsTests(unittest.TestCase):
    def test_matches_query(self):
        self.assertTrue(matches_query("platfor", "my platformer"))
        self.assertFalse(matches_query("form", "my platformer"))
        self.assertTrue(matches_query("coyote time",
                                      "time for coyote jumps"))
        self.assertTrue(matches_query("griff_patch", "griff_patch"))
        self.assertTrue(matches_query("[b]", "[b]bold[/b]"))
        self.assertFalse(matches_query("[b]", "bold"))
        self.assertTrue(matches_query("", "anything"))


class ApiSearchTests(SearchTestCase):
    def test_api_search_pagination(self):
        newer = [post(1000 + i, day=2) for i in range(60)]
        self.db.upsert_posts(newer)
        self.cache.add([{**p, "topic_title": "Platformer help"}
                        for p in newer])
        self.db.upsert_posts([post(1, day=1,
                                   body_text="common oldtimer",
                                   body_bbcode="")])
        server = serve(self.app, "127.0.0.1", 0)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever,
                         daemon=True).start()
        try:
            def get(path):
                with urllib.request.urlopen(
                        f"http://127.0.0.1:{port}{path}",
                        timeout=10) as resp:
                    return json.loads(resp.read())
            page1 = get("/api/search?q=common&limit=50&offset=0")
            page2 = get("/api/search?q=common&limit=50&offset=50")
        finally:
            server.shutdown()
            server.server_close()
        ids1 = [p["id"] for p in page1["posts"]]
        ids2 = [p["id"] for p in page2["posts"]]
        self.assertEqual(len(ids1), 50)
        self.assertIn(1, ids2)
        self.assertFalse(set(ids1) & set(ids2))


if __name__ == "__main__":
    unittest.main()
