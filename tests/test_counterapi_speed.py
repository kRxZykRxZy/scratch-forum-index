"""CounterAPI read-only sync + speed defaults/backpressure tests.

CounterAPI v2 (verified): GET returns up_count, /up adds exactly 1,
/reset ignores any value and resets to 0 with no up_count in the
response, and there is no absolute-set endpoint. It must never be
written; the posts total persists in Turso scrape_state instead.
"""
import io
import json
import os
import sys
import tempfile
import threading
import urllib.error
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index import parser
from forum_index.cache import LatestPostsCache
from forum_index.config import CONFIG, Config
from forum_index.db import (Database, _PIPELINE_MAX_ARGS,
                            _PIPELINE_MAX_SPLIT_DEPTH,
                            _PIPELINE_MAX_STATEMENTS)
from forum_index.scraper import Scraper
from forum_index.web import App, post_body_html
from tests.test_index import POSTS_HTML

ROOT = os.path.join(os.path.dirname(__file__), "..")


def make_db(tmp, **overrides):
    config = Config()
    config.counterapi_namespace = ""  # opt-in per test
    config.turso_url = ""
    config.turso_token = ""
    config.database_path = os.path.join(tmp, "test.db")
    config.db_flush_seconds = 60
    config.posts_count_refresh_seconds = 0
    config.posts_count_baseline = 0
    config.posts_counter_epoch = "2026-12-14-reset"
    for key, value in overrides.items():
        setattr(config, key, value)
    db = Database(config)
    db.init_schema()
    return db


def post(pid, **kw):
    row = {"id": pid, "topic_id": 100, "category_id": 7,
           "author": "alice", "body_text": f"post {pid}",
           "body_bbcode": f"[b]post {pid}[/b]",
           "created_at": "2026-12-13 10:00:00", "position": pid}
    row.update(kw)
    return row


class CounterApiReadOnlyTests(unittest.TestCase):
    def _db_with_remote(self, tmp, remote, local_total=927_000):
        db = make_db(tmp, counterapi_namespace="ws",
                     counterapi_counter="posts",
                     counterapi_token="test-token")
        with db._posts_count_lock:
            db._posts_by_category = {"uncategorised": local_total}
            db._posts_count_total = local_total
        urls = []

        def fake_urlopen(request, timeout=5):
            urls.append(request.full_url)
            body = json.dumps(
                {"data": {"up_count": remote}}).encode()
            return io.BytesIO(body)

        return db, urls, fake_urlopen

    def test_startup_pull_never_resets_or_writes(self):
        with tempfile.TemporaryDirectory() as tmp:
            # Remote was zeroed by the old reset sync: a small
            # remote must not drag the restored total down.
            db, urls, fake = self._db_with_remote(tmp, remote=3)
            try:
                with mock.patch("forum_index.db.urllib.request.urlopen",
                                fake):
                    db._counterapi_worker()
                    # No periodic sync: starting again is a no-op
                    # once the one-shot pull has run.
                    db._counterapi_pull_started = True
                    db._start_counterapi_sync()
                self.assertEqual(len(urls), 1)
                self.assertNotIn("/reset", urls[0])
                self.assertNotIn("/up", urls[0])
                self.assertEqual(db._posts_count_total, 927_000)
                status = db.posts_count_status()["counterapi"]
                self.assertEqual(status["error"], "")
                self.assertEqual(status["pending"], 0)
                self.assertFalse(status["writes_enabled"])
                self.assertEqual(status["mode"],
                                 "read_only_startup_pull")
                self.assertIn("no absolute-set", status["reason"])
                self.assertEqual(status["remote_total"], 3)
            finally:
                db.close()

    def test_startup_pull_only_raises_local(self):
        with tempfile.TemporaryDirectory() as tmp:
            db, urls, fake = self._db_with_remote(
                tmp, remote=950_000, local_total=927_000)
            try:
                with mock.patch("forum_index.db.urllib.request.urlopen",
                                fake):
                    db._counterapi_worker()
                self.assertEqual(db._posts_count_total, 950_000)
                self.assertEqual(db._counterapi_error, "")
            finally:
                db.close()

    def test_write_suffixes_refused_before_network(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = make_db(tmp, counterapi_namespace="ws")
            try:
                with mock.patch(
                        "forum_index.db.urllib.request.urlopen") as net:
                    for suffix in ("/reset?value=927000", "/reset",
                                   "/up", "/up?value=5"):
                        with self.assertRaises(ValueError):
                            db._counterapi_request(suffix)
                    net.assert_not_called()
            finally:
                db.close()

    def test_counter_name_default_is_posts_6533(self):
        self.assertEqual(CONFIG.counterapi_counter, "posts-6533")
        with open(os.path.join(ROOT, ".env.example")) as fh:
            self.assertIn("COUNTERAPI_COUNTER=posts-6533", fh.read())
        with open(os.path.join(ROOT, "render.yaml")) as fh:
            self.assertIn('key: COUNTERAPI_COUNTER\n'
                          '        value: "posts-6533"', fh.read())

    def test_no_reset_call_in_source(self):
        with open(os.path.join(ROOT, "forum_index", "db.py")) as fh:
            source = fh.read()
        self.assertNotIn("/reset?value=", source)
        self.assertNotIn("_counterapi_pending +=", source)

    def test_reset_shape_parser_accepted_never_called(self):
        # Live reset response shape: code 200, data.name, NO
        # up_count. Parser accepts it (synced = total sent);
        # we still never call /reset (guard test above).
        shape = {"code": 200,
                 "data": {"name": "Post Counter", "slug": "posts"}}
        self.assertEqual(
            Database._counterapi_parse(shape, sent_total=929_269),
            929_269)
        self.assertIsNone(Database._counterapi_parse(shape))
        self.assertEqual(Database._counterapi_parse(
            {"data": {"up_count": 0}}), 0)

    def test_missing_posts_counter_404_graceful(self):
        with tempfile.TemporaryDirectory() as tmp:
            db, urls, _fake = self._db_with_remote(
                tmp, remote=0, local_total=929_269)
            db.config.counterapi_counter = "posts-6533"
            try:
                def fake_404(request, timeout=5):
                    urls.append(request.full_url)
                    raise urllib.error.HTTPError(
                        request.full_url, 404, "Counter not found",
                        None, None)
                with mock.patch(
                        "forum_index.db.urllib.request.urlopen",
                        fake_404):
                    db._counterapi_worker()  # must not crash
                self.assertEqual(db._posts_count_total, 929_269)
                status = db.posts_count_status()["counterapi"]
                self.assertEqual(status["error"], "")
                self.assertEqual(status["pending"], 0)
                self.assertTrue(status["counter_missing"])
                self.assertEqual(status["counter"], "posts-6533")
                self.assertIn("create the 'posts-6533' counter",
                              status["action_required"])
                self.assertTrue(urls[0].endswith("/posts-6533"))
            finally:
                db.close()

    def test_live_total_929269_categories_preserved(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = make_db(tmp)  # baseline 0
            try:
                db.set_state("posts_counter_v1", json.dumps({
                    "total": 929_269,
                    "by_category": {"5": 98_806, "6": 104_314,
                                    "7": 726_149},
                    "seeded": False,
                    "epoch": "2026-12-14-reset"}), immediate=True)
                db._restore_posts_counter_state()
                self.assertEqual(db._posts_count_total, 929_269)
                self.assertEqual(
                    sum(db._posts_by_category.values()), 929_269)
                self.assertEqual(db._posts_by_category["7"], 726_149)
            finally:
                db.close()


class CounterRestoreTests(unittest.TestCase):
    def test_state_restore_wins_over_baseline_zero(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = make_db(tmp)  # baseline 0, epoch 2026-12-14-reset
            try:
                db.set_state("posts_counter_v1", json.dumps({
                    "total": 927_000,
                    "by_category": {"7": 900_000,
                                    "uncategorised": 27_000},
                    "seeded": False,
                    "epoch": "2026-12-14-reset",
                    "updated_at": "2026-12-14 16:00:00"}),
                    immediate=True)
                db._restore_posts_counter_state()
                self.assertEqual(db._posts_count_total, 927_000)
                self.assertTrue(db._posts_count_authoritative)
            finally:
                db.close()

    def test_state_restore_empty_by_category_and_epoch_guard(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = make_db(tmp)
            try:
                db.set_state("posts_counter_v1", json.dumps({
                    "total": 123_456, "by_category": {},
                    "epoch": "2026-12-14-reset"}), immediate=True)
                db._restore_posts_counter_state()
                self.assertEqual(db._posts_count_total, 123_456)
                # Different epoch = reset: ignored.
                db2_total = db._posts_count_total
                db.set_state("posts_counter_v1", json.dumps({
                    "total": 999_999, "by_category": {"7": 999_999},
                    "epoch": "other-epoch"}), immediate=True)
                db._restore_posts_counter_state()
                self.assertEqual(db._posts_count_total, db2_total)
            finally:
                db.close()

    def test_larger_baseline_seed_stands(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = make_db(tmp, posts_count_baseline=500_000)
            try:
                db.set_state("posts_counter_v1", json.dumps({
                    "total": 10, "by_category": {"7": 10},
                    "epoch": "2026-12-14-reset"}), immediate=True)
                db._restore_posts_counter_state()
                self.assertEqual(db._posts_count_total, 500_000)
            finally:
                db.close()

    def test_flush_persists_counter_including_slice(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = make_db(tmp, posts_count_baseline=927_000)
            try:
                db.upsert_posts([post(i) for i in range(1, 4)])
                db.flush_buffer(reason="test")
                state = json.loads(db.get_state("posts_counter_v1"))
                # Includes the 3 just-committed posts (no one-slice
                # lag), so a redeploy restores 927,003.
                self.assertEqual(state["total"], 927_003)
                self.assertEqual(state["epoch"], "2026-12-14-reset")
                self.assertEqual(state["counterapi"]["pending"], 0)
                self.assertFalse(
                    state["counterapi"]["writes_enabled"])
            finally:
                db.close()


class BackfillSkipTests(unittest.TestCase):
    def test_parser_skips_bbcode(self):
        with_bbcode = parser.parse_posts(POSTS_HTML, 1, 7)
        without = parser.parse_posts(POSTS_HTML, 1, 7,
                                     include_bbcode=False)
        self.assertTrue(all(p["body_bbcode"] for p in with_bbcode))
        self.assertTrue(all(p["body_text"] for p in without))
        self.assertTrue(all(p["body_bbcode"] == "" for p in without))
        # UI falls back to plain text when BBCode is absent.
        self.assertIn(without[0]["body_text"][:10],
                      post_body_html(without[0]))

    def test_backfill_store_skips_bbcode_and_cache_latest_fills(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = make_db(tmp)
            cache = LatestPostsCache(100_000_000)
            topic = {"id": 100, "category_id": 7, "title": "t"}
            try:
                backfill = Scraper(db, cache, rps=5, processes=1,
                                   cpu_mode="backfill")
                self.assertFalse(
                    backfill._posts_payload(100, 7, 1)["include_bbcode"])
                backfill._store_posts([post(1)], topic)
                self.assertEqual(len(cache), 0)  # no cache insert
                db.flush_buffer()
                row = db.post(1)
                self.assertEqual(row["body_bbcode"], "")
                self.assertEqual(row["body_text"], "post 1")

                latest = Scraper(db, cache, rps=5, processes=1,
                                 cpu_mode="latest")
                self.assertTrue(
                    latest._posts_payload(100, 7, 1)["include_bbcode"])
                latest._store_posts([post(1), post(2)], topic)
                self.assertEqual(len(cache), 2)  # recent cached
                db.flush_buffer()
                # Reindex/latest fills BBCode in for the same post.
                self.assertEqual(db.post(1)["body_bbcode"],
                                 "[b]post 1[/b]")
            finally:
                db.close()

    def test_cache_recent_only_skips_old_outside_window(self):
        cache = LatestPostsCache(max_bytes=9_000, body_chars=100)
        newest = [{"id": i, "created_at": f"2026-01-{i:02d}",
                   "body_text": "x" * 50, "body_bbcode": ""}
                  for i in range(1, 30)]
        cache.refresh(list(reversed(newest)))
        before = len(cache)
        retained = cache.add(
            [{"id": 9999, "created_at": "2012-01-01",
              "body_text": "old", "body_bbcode": ""}],
            recent_only=True)
        self.assertEqual(retained, 0)
        self.assertEqual(len(cache), before)
        self.assertIsNone(cache.get_post(9999))


class DefaultsAndPipelineTests(unittest.TestCase):
    def test_defaults(self):
        self.assertEqual(CONFIG.scrape_rps, 50.0)
        self.assertEqual(CONFIG.scrape_workers, 32)
        self.assertEqual(CONFIG.scrape_queue_size, 256)
        self.assertEqual(CONFIG.scrape_prefetch_pages, 512)
        self.assertEqual(CONFIG.scrape_http_connections, 128)
        self.assertEqual(CONFIG.write_batch_rows, 100)
        self.assertEqual(CONFIG.write_pipeline_max_bytes, 524_288)
        self.assertEqual(CONFIG.write_pipeline_timeout_seconds, 15.0)
        self.assertEqual(CONFIG.db_flush_slice_rows, 2000)
        self.assertEqual(_PIPELINE_MAX_STATEMENTS, 100)
        self.assertEqual(_PIPELINE_MAX_ARGS, 12_000)
        self.assertEqual(_PIPELINE_MAX_SPLIT_DEPTH, 6)

    def test_templates_agree(self):
        with open(os.path.join(ROOT, ".env.example")) as fh:
            example = fh.read()
        for line in ("SCRAPE_RPS=50", "SCRAPE_WORKERS=32",
                     "SCRAPE_QUEUE_SIZE=256",
                     "SCRAPE_PREFETCH_PAGES=512",
                     "SCRAPE_HTTP_CONNECTIONS=128",
                     "WRITE_BATCH_ROWS=100",
                     "WRITE_PIPELINE_MAX_BYTES=524288",
                     "WRITE_PIPELINE_TIMEOUT_SECONDS=15",
                     "DB_FLUSH_SLICE_ROWS=2000"):
            self.assertIn(line, example)
        with open(os.path.join(ROOT, "render.yaml")) as fh:
            render = fh.read()
        for key, value in (("SCRAPE_RPS", "50"),
                           ("SCRAPE_WORKERS", "32"),
                           ("SCRAPE_QUEUE_SIZE", "256"),
                           ("SCRAPE_PREFETCH_PAGES", "512"),
                           ("SCRAPE_HTTP_CONNECTIONS", "128"),
                           ("WRITE_BATCH_ROWS", "100"),
                           ("WRITE_PIPELINE_MAX_BYTES", "524288"),
                           ("WRITE_PIPELINE_TIMEOUT_SECONDS", "15"),
                           ("DB_FLUSH_SLICE_ROWS", "2000")):
            self.assertIn(f'key: {key}\n        value: "{value}"',
                          render, key)

    def test_pipeline_chunks_use_new_caps(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = make_db(tmp)
            try:
                # 250 small statements: statement cap 100 binds.
                chunks = db._pipeline_chunks(
                    [("INSERT INTO t VALUES (?)", [i])
                     for i in range(250)])
                self.assertEqual([len(c) for c in chunks],
                                 [100, 100, 50])
                # Args cap: 100-arg statements, 12,000 args binds.
                chunks = db._pipeline_chunks(
                    [("INSERT INTO t VALUES (?)", [0] * 100)
                     for _ in range(200)])
                self.assertTrue(all(
                    sum(len(args) for _i, (_sql, args) in chunk)
                    <= _PIPELINE_MAX_ARGS for chunk in chunks))
                stats = db.buffer_stats()
                self.assertEqual(stats["write_pipeline_max_bytes"],
                                 524_288)
                self.assertEqual(
                    stats["write_pipeline_max_statements"], 100)
                self.assertEqual(stats["write_pipeline_max_args"],
                                 12_000)
                self.assertEqual(stats["flush_slice_rows"], 2000)
                self.assertEqual(stats["write_batch_rows"], 100)
            finally:
                db.close()

    def test_old_persisted_admin_rps_ignored(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = make_db(tmp)
            try:
                # v2 value saved under the old 10 req/s default.
                db.set_state("admin_rps", "10.0", immediate=True)
                db.set_state("admin_rps_version", "2", immediate=True)
                app = App(db, LatestPostsCache(1_000_000))
                self.assertEqual(app.rps, CONFIG.scrape_rps)
                self.assertEqual(app.rps_source, "env_default")
                # A fresh admin save (v3, cap 100) persists.
                self.assertEqual(app.set_rps(75)["rps"], 75.0)
                restarted = App(db, LatestPostsCache(1_000_000))
                self.assertEqual(restarted.rps, 75.0)
                self.assertEqual(restarted.rps_source, "admin")
            finally:
                db.close()


class BackpressureTests(unittest.TestCase):
    def test_gate_is_byte_cap_only_not_queue_full(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = make_db(tmp)
            try:
                scraper = Scraper(db, None, rps=5, processes=1,
                                  queue_size=4)
                # Simulate a completely full write queue.
                scraper._pipeline = mock.Mock(depth=10_000)
                db.buffer_max_bytes = 100_000_000
                db.buffer_approx_bytes = lambda: 0
                self.assertTrue(scraper._prefetch_gate_open())
                # Row count alone never gates either.
                db.buffer_approx_bytes = lambda: 50_000_000
                self.assertTrue(scraper._prefetch_gate_open())
                # Near the 100MB byte cap: gate closes + async
                # drain is requested (never a synchronous flush).
                requests = []
                db.request_flush_async = requests.append
                db.buffer_approx_bytes = lambda: 95_000_000
                self.assertFalse(scraper._prefetch_gate_open())
                self.assertEqual(requests, ["prefetch-backpressure"])
            finally:
                db.close()

    def test_buffer_add_never_flushes_synchronously(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = make_db(tmp)
            try:
                db.buffer_max_bytes = 1  # over cap immediately
                flush_threads = []
                real_flush = db.flush_buffer

                def recording_flush(*args, **kwargs):
                    flush_threads.append(threading.current_thread().name)
                    return real_flush(*args, **kwargs)

                with mock.patch.object(db, "flush_buffer",
                                       recording_flush):
                    db.upsert_posts([post(i) for i in range(1, 50)])
                    # Writer returned without flushing; any flush
                    # runs on the dedicated worker thread only.
                    self.assertNotIn(threading.current_thread().name,
                                     flush_threads)
                    deadline = time.monotonic() + 5
                    while db.buffer_stats()["buffered_posts"] \
                            and time.monotonic() < deadline:
                        time.sleep(0.02)
                # Async worker drained it (cap trigger), writer
                # never waited for that.
                self.assertEqual(
                    db.buffer_stats()["buffered_posts"], 0)
            finally:
                db.close()

    def test_refresh_cache_queues_async_flush(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = make_db(tmp)
            try:
                db.upsert_posts([post(1)])
                app = App(db, LatestPostsCache(1_000_000))
                # Stub the async queue so the worker cannot run the
                # flush during the assertion: refresh_cache itself
                # must queue, never flush synchronously.
                with mock.patch.object(db, "flush_buffer") as sync, \
                        mock.patch.object(
                            db, "request_flush_async",
                            return_value={"flush_queued": True}
                        ) as async_req:
                    app.refresh_cache()
                    sync.assert_not_called()
                    async_req.assert_called_once_with(
                        reason="cache_refresh")
            finally:
                db.close()


if __name__ == "__main__":
    unittest.main()
