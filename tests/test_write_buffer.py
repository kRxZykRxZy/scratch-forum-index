"""Write-buffer tests: scraped rows flush to the DB every
DB_FLUSH_SECONDS (default 600 = 10 minutes), early only at the
100MB byte cap (no row cap), or via async admin Flush now.
Cache/UI reads see
buffered rows immediately; checkpoints never persist ahead of rows."""
import json
import os
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index.cache import LatestPostsCache
from forum_index.config import CONFIG, Config
from forum_index.db import Database
from forum_index.scraper import Scraper
from forum_index.web import App, serve


def buffered_db(tmp, flush_seconds=60, max_bytes=100_000_000):
    config = Config()
    config.counterapi_namespace = ""  # hermetic: no real CounterAPI pull
    config.turso_url = ""
    config.turso_token = ""
    config.database_path = os.path.join(tmp, "test.db")
    config.db_flush_seconds = flush_seconds
    config.db_buffer_max_bytes = max_bytes
    db = Database(config)
    db.init_schema()
    return db


def post(pid, topic_id=100, **extra):
    return {"id": pid, "topic_id": topic_id, "category_id": 7,
            "author": "alice", "body_text": f"post {pid}",
            "body_bbcode": f"[b]post {pid}[/b]",
            "created_at": "2026-12-13 10:00:00", "position": pid,
            **extra}


def wait_until(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


def raw_count(db, table):
    return db.query(f"SELECT COUNT(*) AS n FROM {table}")[0]["n"]


class BufferTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = buffered_db(self.tmp.name)

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def test_rows_buffer_then_flush_in_one_batch(self):
        self.db.upsert_categories([{"id": 7, "name": "Help with Scripts"}])
        self.db.upsert_topics([{"id": 100, "category_id": 7,
                                "title": "cloud help", "author": "alice"}])
        self.db.upsert_posts([post(1), post(2)])
        # Nothing in the DB yet...
        self.assertEqual(raw_count(self.db, "posts"), 0)
        self.assertEqual(raw_count(self.db, "topics"), 0)
        self.assertEqual(raw_count(self.db, "categories"), 0)
        stats = self.db.buffer_stats()
        self.assertTrue(stats["enabled"])
        self.assertEqual(stats["flush_seconds"], 60)
        self.assertEqual(stats["buffered_posts"], 2)
        self.assertEqual(stats["buffered_topics"], 1)
        self.assertEqual(stats["buffered_categories"], 1)
        self.assertEqual(stats["buffered_total"], 4)
        self.assertGreater(stats["buffer_approx_bytes"], 0)
        self.assertTrue(stats["next_flush_at"])
        self.assertGreater(stats["seconds_until_flush"], 50)
        # ...but reads/UI see buffered rows immediately.
        self.assertEqual(self.db.post(1)["topic_title"], "cloud help")
        self.assertEqual(self.db.post(1)["category_name"],
                         "Help with Scripts")
        self.assertEqual([p["id"] for p in self.db.latest_posts(10)],
                         [2, 1])
        self.assertEqual([p["id"] for p in
                          self.db.posts_in_topic(100)], [1, 2])
        self.assertEqual(self.db.count_posts_in_topic(100), 2)
        self.assertEqual(self.db.topic(100)["title"], "cloud help")
        self.assertEqual(self.db.categories()[0]["name"],
                         "Help with Scripts")
        self.assertEqual(self.db.topics_with_posts([100, 101]), {100})
        self.assertEqual([p["id"] for p in
                          self.db.search_posts(q="post 2")], [2])

        result = self.db.flush_buffer(reason="test")
        self.assertEqual(result["buffered_total"], 0)
        self.assertEqual(result["last_flush_rows"], 4)
        self.assertEqual(result["last_flush_reason"], "test")
        self.assertTrue(result["last_flush_at"])
        self.assertEqual(raw_count(self.db, "posts"), 2)
        self.db.refresh_posts_count()
        self.assertEqual(self.db.stats()["posts"], 2)

    def test_dedupe_in_buffer_last_wins_preserves_nonempty(self):
        self.db.upsert_posts([post(1), post(1, body_text="edited",
                                            body_bbcode="")])
        self.assertEqual(self.db.buffer_stats()["buffered_posts"], 1)
        self.db.flush_buffer()
        row = self.db.post(1)
        self.assertEqual(row["body_text"], "edited")
        self.assertEqual(row["body_bbcode"], "[b]post 1[/b]")  # preserved
        self.assertEqual(raw_count(self.db, "posts"), 1)

    def test_cache_updates_immediately_before_flush(self):
        cache = LatestPostsCache(100_000_000)
        scraper = Scraper(self.db, cache, rps=5, processes=1,
                          cpu_mode="latest")
        topic = {"id": 100, "category_id": 7, "title": "cloud help"}
        scraper._store_posts([post(5)], topic)
        self.assertEqual([p["id"] for p in cache.latest(10)], [5])
        self.assertEqual(raw_count(self.db, "posts"), 0)  # not flushed
        self.db.flush_buffer()
        self.assertEqual(raw_count(self.db, "posts"), 1)

    def test_checkpoints_buffer_with_rows_and_overlay_reads(self):
        self.db.upsert_posts([post(1)])
        self.db.set_state("topic_page:100", "done")
        self.db.set_states({"category_page:7": "3"})
        # Reads overlay the buffer; raw DB has neither rows nor state.
        self.assertEqual(self.db.get_state("topic_page:100"), "done")
        self.assertEqual(
            self.db.get_states(["category_page:7", "missing"]),
            {"category_page:7": "3"})
        # (scrape_state also holds the FTS backfill marker written by
        # init_schema, so count only the checkpoint keys here.)
        checkpoints = lambda: self.db.query(
            "SELECT COUNT(*) AS n FROM scrape_state "
            "WHERE key IN ('topic_page:100', 'category_page:7')"
        )[0]["n"]
        self.assertEqual(checkpoints(), 0)
        self.assertEqual(raw_count(self.db, "posts"), 0)
        self.db.flush_buffer()
        self.assertEqual(raw_count(self.db, "posts"), 1)
        self.assertEqual(checkpoints(), 2)

    def test_record_run_does_not_force_flush(self):
        # Regression: record_run used to force a full synchronous
        # flush; two timed-out Turso statements there aborted a
        # finished background scrape. History must land without
        # draining (or failing on) the write buffer.
        self.db.upsert_posts([post(1)])
        self.db.record_run("latest", "2026-12-13 10:00:00", 1, 1, 1, 0)
        self.assertEqual(raw_count(self.db, "posts"), 0)
        self.assertEqual(raw_count(self.db, "scrape_runs"), 1)
        self.assertEqual(self.db.buffer_stats()["buffered_posts"], 1)
        self.db.flush_buffer()
        self.assertEqual(raw_count(self.db, "posts"), 1)

    def test_flush_failure_retains_buffer_then_recovers(self):
        self.db.upsert_posts([post(1)])
        original = self.db._write_posts

        def boom(posts):
            raise RuntimeError("turso down")

        self.db._write_posts = boom
        with self.assertRaises(RuntimeError):
            self.db.flush_buffer()
        stats = self.db.buffer_stats()
        self.assertEqual(stats["buffered_posts"], 1)  # retained
        self.assertIn("turso down", stats["last_flush_error"])
        self.db._write_posts = original
        self.db.flush_buffer()
        self.assertEqual(raw_count(self.db, "posts"), 1)
        self.assertEqual(self.db.buffer_stats()["last_flush_error"], "")

    def test_close_flushes(self):
        self.db.upsert_posts([post(9)])
        self.db.close()
        # Reopen write-through to inspect what close() persisted.
        config = Config()
        config.counterapi_namespace = ""  # hermetic: no real CounterAPI pull
        config.turso_url = ""
        config.turso_token = ""
        config.database_path = os.path.join(self.tmp.name, "test.db")
        config.db_flush_seconds = 0
        reopened = Database(config)
        self.assertEqual(raw_count(reopened, "posts"), 1)
        reopened.close()
        self.db = reopened  # tearDown closes again (idempotent)


class TimerAndCapTests(unittest.TestCase):
    def test_timer_flushes_every_interval(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = buffered_db(tmp, flush_seconds=0.2)
            try:
                db.upsert_posts([post(1)])
                self.assertEqual(raw_count(db, "posts"), 0)
                deadline = time.monotonic() + 3
                while raw_count(db, "posts") == 0 \
                        and time.monotonic() < deadline:
                    time.sleep(0.05)
                self.assertEqual(raw_count(db, "posts"), 1)
                self.assertEqual(db.buffer_stats()["last_flush_reason"],
                                 "timer")
            finally:
                db.close()

    def test_no_row_cap_rows_stay_buffered(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = buffered_db(tmp, flush_seconds=60)
            try:
                db.flush_slice_rows = 5
                # Far past a slice and any old row cap: still buffered
                # until the timer or a manual flush.
                db.upsert_posts([post(i) for i in range(1, 2001)])
                time.sleep(0.3)
                self.assertEqual(raw_count(db, "posts"), 0)
                self.assertEqual(db.buffer_stats()["buffered_posts"],
                                 2000)
                self.assertNotIn("buffer_max_rows", db.buffer_stats())
                db.request_flush_async("admin")
                self.assertTrue(wait_until(
                    lambda: raw_count(db, "posts") == 2000))
                self.assertEqual(db.buffer_stats()["buffered_total"], 0)
                self.assertEqual(db.buffer_stats()["last_flush_reason"],
                                 "admin")
            finally:
                db.close()

    def test_byte_cap_flushes_early(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = buffered_db(tmp, flush_seconds=60, max_bytes=2000)
            try:
                db.upsert_posts([post(1, body_text="x" * 5000)])
                self.assertTrue(wait_until(
                    lambda: raw_count(db, "posts") == 1))
                self.assertEqual(db.buffer_stats()["buffered_total"], 0)
            finally:
                db.close()

    def test_write_through_when_flush_seconds_zero(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = buffered_db(tmp, flush_seconds=0)
            try:
                self.assertFalse(db.buffer_stats()["enabled"])
                db.upsert_posts([post(1)])
                self.assertEqual(raw_count(db, "posts"), 1)
            finally:
                db.close()


class AdminBufferTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = buffered_db(self.tmp.name)
        self.cache = LatestPostsCache(100_000_000)
        self._old_password = CONFIG.admin_password
        CONFIG.admin_password = "test-admin-password"
        self.app = App(self.db, self.cache)
        self.server = serve(self.app, "127.0.0.1", 0)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever,
                         daemon=True).start()
        self.token = self.app.make_admin_token()

    def tearDown(self):
        self.server.shutdown()
        CONFIG.admin_password = self._old_password
        self.db.close()
        self.tmp.cleanup()

    def request(self, path, body=None, admin=False):
        headers = {"Content-Type": "application/json"}
        if admin:
            headers["Authorization"] = f"Bearer {self.token}"
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}",
            data=json.dumps(body).encode() if body is not None else None,
            headers=headers,
            method="POST" if body is not None else "GET")
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, json.loads(resp.read())
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read())

    def test_admin_stats_and_flush_button_endpoint(self):
        self.db.upsert_posts([post(1), post(2)])
        status, stats = self.request("/api/admin/stats", admin=True)
        self.assertEqual(status, 200)
        self.assertEqual(stats["db_buffer"]["buffered_posts"], 2)
        self.assertTrue(stats["db_buffer"]["next_flush_at"])
        # Unauthorised flush is refused and writes nothing.
        status, _ = self.request("/api/admin/flush", body={})
        self.assertEqual(status, 401)
        self.assertEqual(raw_count(self.db, "posts"), 0)
        # Admin Flush now queues an async drain; progress in stats.
        status, payload = self.request("/api/admin/flush", body={},
                                       admin=True)
        self.assertEqual(status, 200)
        self.assertTrue(payload["flushed"])
        self.assertTrue(payload["flush_queued"])
        self.assertTrue(wait_until(
            lambda: raw_count(self.db, "posts") == 2))
        self.assertTrue(wait_until(
            lambda: self.db.buffer_stats()["buffered_total"] == 0
            and self.db.buffer_stats()["last_flush_reason"] == "admin"))
        self.assertEqual(self.db.buffer_stats()["last_flush_reason"],
                         "admin")

    def test_pause_flushes_buffer(self):
        self.db.upsert_posts([post(3)])
        self.assertFalse(self.app.pause_scrape())  # nothing running
        self.assertEqual(raw_count(self.db, "posts"), 1)
        self.assertEqual(self.db.buffer_stats()["last_flush_reason"],
                         "pause")




class TursoPipelineShapeTests(unittest.TestCase):
    def test_close_result_entry_is_truncated(self):
        # Live bug: Turso sometimes returns a result for the trailing
        # "close" request, making query_many unpack 3 values for 2
        # queries (/api/stats 500). Results must match statements.
        import io
        from unittest import mock
        from forum_index.db import TursoClient
        payload = {"results": [
            {"type": "ok", "response": {"type": "execute", "result": {
                "cols": [{"name": "n"}],
                "rows": [[{"type": "integer", "value": "7"}]]}}},
            {"type": "ok", "response": {"type": "execute", "result": {
                "cols": [], "rows": []}}},
            {"type": "ok", "response": {"type": "close"}},
        ]}
        client = TursoClient("turso://example.turso.io", "token")
        fake_resp = mock.MagicMock()
        fake_resp.read.return_value = json.dumps(payload).encode()
        fake_resp.__enter__ = lambda s: fake_resp
        fake_resp.__exit__ = lambda s, *a: False
        with mock.patch("urllib.request.urlopen", return_value=fake_resp):
            results = client.pipeline(
                [("SELECT 7 AS n", []), ("SELECT 1", [])])
        self.assertEqual(len(results), 2)
        self.assertEqual(results[0], [{"n": 7}])



class FakePipelineTurso:
    """Turso stand-in: records attempts, commits only on success.

    ``fail(statements)`` returns an exception to raise for that
    pipeline, or None to let it commit."""

    def __init__(self, fail=None):
        self.fail = fail
        self.lock = threading.Lock()
        self.attempts = []    # (statement_count, total_args)
        self.committed = []   # (sql, args) that committed

    def pipeline(self, statements):
        with self.lock:
            self.attempts.append(
                (len(statements), sum(len(a) for _, a in statements)))
            error = self.fail(statements) if self.fail else None
            if error is not None:
                raise error
            self.committed.extend(
                (sql, list(args)) for sql, args in statements)
            return [[] for _ in statements]

    def committed_post_ids(self):
        ids = []
        for sql, args in self.committed:
            if sql.startswith("INSERT INTO posts"):
                ids.extend(args[::10])  # 10 cols/row, id first
        return ids

    def committed_state_keys(self):
        return [args[0] for sql, args in self.committed
                if "scrape_state" in sql]

    def clear(self):
        with self.lock:
            self.attempts.clear()
            self.committed.clear()


def fake_turso_db(tmp, fail=None):
    """Buffered DB whose writes go to a FakePipelineTurso."""
    db = buffered_db(tmp)
    fake = FakePipelineTurso(fail)
    db.turso = fake
    db._retry_delays = (0.0,)  # no backoff sleep in tests
    return db, fake


class FlushResilienceTests(unittest.TestCase):
    """2026-12-13 live bottleneck: 1,250-row pipelines timed out,
    the whole 60s snapshot merged back and retried as one batch,
    cap flushes stalled writers/fetchers, measured rps collapsed."""

    def test_large_pipeline_timeout_splits_and_commits_all(self):
        with tempfile.TemporaryDirectory() as tmp:
            # Any pipeline over 1200 bind args times out (one
            # 100-post statement is 1000 args, so only lone
            # statements commit after splitting).
            db, fake = fake_turso_db(tmp, fail=lambda stmts: (
                TimeoutError("The read operation timed out")
                if sum(len(a) for _, a in stmts) > 1200 else None))
            try:
                base = db.buffer_stats()["flush_count"]
                db.upsert_posts([post(i) for i in range(1, 601)])
                db.flush_buffer(reason="test")
                # Split-and-retry committed everything exactly once.
                self.assertEqual(sorted(fake.committed_post_ids()),
                                 list(range(1, 601)))
                self.assertEqual(db.buffer_stats()["buffered_total"], 0)
                self.assertEqual(db.buffer_stats()["flush_count"],
                                 base + 1)
                # It really did try big pipelines first, then split.
                self.assertTrue(any(args > 1200
                                    for _, args in fake.attempts))
            finally:
                db.close()

    def test_one_chunk_failure_keeps_progress_retry_only_failed(self):
        with tempfile.TemporaryDirectory() as tmp:
            # The statement containing post 250 always fails; its
            # 100-row statement is ids 201..300.
            db, fake = fake_turso_db(tmp, fail=lambda stmts: (
                RuntimeError("chunk boom")
                if any(sql.startswith("INSERT INTO posts")
                       and 250 in args[::10] for sql, args in stmts)
                else None))
            try:
                base = db.buffer_stats()["flush_count"]
                db.upsert_posts([post(i) for i in range(1, 601)])
                db.set_state("topic_page:100", "done")
                with self.assertRaises(RuntimeError):
                    db.flush_buffer(reason="test")
                # 500 committed and counted; only the failed
                # statement's 100 rows merged back.
                self.assertEqual(
                    sorted(fake.committed_post_ids()),
                    [i for i in range(1, 601) if not 201 <= i <= 300])
                stats = db.buffer_stats()
                self.assertEqual(stats["buffered_posts"], 100)
                self.assertEqual(
                    sorted(p["id"] for p in db.buffered_rows("posts")),
                    list(range(201, 301)))
                self.assertEqual(stats["flush_count"], base + 1)
                self.assertEqual(stats["flushed_rows_total"], 500)
                self.assertIn("chunk boom", stats["last_flush_error"])
                # Checkpoint held: never ahead of its failed rows.
                self.assertEqual(fake.committed_state_keys(), [])
                self.assertEqual(stats["buffered_states"], 1)
                # Heal and retry: ONLY the failed 100 + state re-send.
                fake.fail = None
                fake.clear()
                db.flush_buffer(reason="test")
                self.assertEqual(sorted(fake.committed_post_ids()),
                                 list(range(201, 301)))
                self.assertEqual(sorted(fake.committed_state_keys()),
                                 ["posts_counter_v1", "topic_page:100"])
                self.assertEqual(db.buffer_stats()["buffered_total"], 0)
                self.assertEqual(db.buffer_stats()["last_flush_error"],
                                 "")
            finally:
                db.close()

    def test_table_failure_keeps_other_tables_and_holds_states(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = buffered_db(tmp)
            try:
                db.upsert_categories([{"id": 7, "name": "Help"}])
                db.upsert_topics([{"id": 100, "category_id": 7,
                                   "title": "t", "author": "a"}])
                db.upsert_posts([post(1)])
                db.set_state("topic_page:100", "done")
                original = db._write_posts
                db._write_posts = lambda posts: (_ for _ in ()).throw(
                    RuntimeError("turso down"))
                with self.assertRaises(RuntimeError):
                    db.flush_buffer()
                # Categories/topics committed; posts+state retained.
                self.assertEqual(raw_count(db, "categories"), 1)
                self.assertEqual(raw_count(db, "topics"), 1)
                self.assertEqual(raw_count(db, "posts"), 0)
                stats = db.buffer_stats()
                self.assertEqual(stats["buffered_posts"], 1)
                self.assertEqual(stats["buffered_states"], 1)
                self.assertEqual(stats["flushed_rows_total"], 2)
                db._write_posts = original
                db.flush_buffer()
                self.assertEqual(raw_count(db, "posts"), 1)
                self.assertEqual(db.buffer_stats()["buffered_total"], 0)
            finally:
                db.close()

    def test_flush_slice_leaves_remainder_and_states_for_last(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = buffered_db(tmp)
            try:
                db.upsert_posts([post(i) for i in range(1, 26)])
                db.set_state("topic_page:100", "done")
                db.flush_buffer(reason="timer", max_rows=10)
                self.assertEqual(raw_count(db, "posts"), 10)
                stats = db.buffer_stats()
                self.assertEqual(stats["buffered_posts"], 15)
                self.assertEqual(stats["buffered_states"], 1)
                # A direct slice leaves the remainder for the next
                # timer/admin drain (worker drains slices itself).
                self.assertGreater(stats["seconds_until_flush"], 50)
                db.flush_buffer(reason="timer", max_rows=10)
                self.assertEqual(raw_count(db, "posts"), 20)
                self.assertEqual(db.buffer_stats()["buffered_states"], 1)
                db.flush_buffer(reason="timer", max_rows=10)
                self.assertEqual(raw_count(db, "posts"), 25)
                stats = db.buffer_stats()
                self.assertEqual(stats["buffered_total"], 0)
                self.assertGreater(stats["seconds_until_flush"], 50)
            finally:
                db.close()

    def test_timer_drains_backlog_in_slices(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = buffered_db(tmp, flush_seconds=0.2)
            try:
                db.flush_slice_rows = 5
                db.upsert_posts([post(i) for i in range(1, 13)])
                deadline = time.monotonic() + 5
                while raw_count(db, "posts") < 12 \
                        and time.monotonic() < deadline:
                    time.sleep(0.05)
                self.assertEqual(raw_count(db, "posts"), 12)
                self.assertGreaterEqual(
                    db.buffer_stats()["flush_count"], 3)  # 5+5+2
            finally:
                db.close()

    def test_cap_flush_never_blocks_writer_behind_flush(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = buffered_db(tmp, flush_seconds=60, max_bytes=2000)
            try:
                db._cap_hard_wait_seconds = 0.2
                db._flush_lock.acquire()  # a flush is "in progress"
                try:
                    started = time.monotonic()
                    # Byte cap hit many times over: must return, not
                    # stall behind the held flush lock or raise.
                    db.upsert_posts([post(i, body_text="x" * 500)
                                     for i in range(1, 11)])
                    elapsed = time.monotonic() - started
                finally:
                    db._flush_lock.release()
                self.assertLess(elapsed, 1.5)
                self.assertLessEqual(db.buffer_stats()["buffered_posts"], 10)
                # Async worker drains back under the cap on its own.
                db.upsert_posts([post(11, body_text="x" * 500)])
                self.assertTrue(wait_until(
                    lambda: raw_count(db, "posts") == 11))
                self.assertEqual(db.buffer_stats()["buffered_total"], 0)
            finally:
                db.close()

    def test_outage_fails_fast_and_retains_everything(self):
        with tempfile.TemporaryDirectory() as tmp:
            db, fake = fake_turso_db(tmp, fail=lambda stmts:
                                     TimeoutError("timed out"))
            try:
                base = db.buffer_stats()["flush_count"]
                db.upsert_posts([post(i) for i in range(1, 2001)])
                with self.assertRaises(RuntimeError):
                    db.flush_buffer(reason="test")
                # Circuit breaker: far fewer attempts than splitting
                # all 40 statements to singles and retrying each.
                self.assertLessEqual(len(fake.attempts), 24)
                stats = db.buffer_stats()
                self.assertEqual(stats["buffered_posts"], 2000)
                self.assertEqual(stats["flush_count"], base)
                self.assertIn("timed out", stats["last_flush_error"])
                fake.fail = None
                db.flush_buffer(reason="test")
                self.assertEqual(sorted(fake.committed_post_ids()),
                                 list(range(1, 2001)))
            finally:
                db.close()

    def test_pipeline_bounds_by_args_and_bytes(self):
        config = Config()
        config.counterapi_namespace = ""  # hermetic: no real CounterAPI pull
        config.db_flush_seconds = 0
        config.turso_url = "turso://example.turso.io"
        config.turso_token = "test-token"
        db = Database(config)
        fake = FakePipelineTurso()
        db.turso = fake
        db._retry_delays = (0.0,)
        sql = "INSERT INTO t VALUES (" + ",".join("?" * 500) + ")"
        db.batch([(sql, ["x" * 100] * 500) for _ in range(20)])
        self.assertEqual(len(fake.committed), 20)
        for stmt_count, total_args in fake.attempts:
            self.assertLessEqual(stmt_count, 100)
            self.assertLessEqual(total_args, 12_000)
        # ~59 KB/statement against a 512 KiB cap: at most
        # 8/pipeline (args cap 12,000 also binds at 24).
        self.assertTrue(all(n <= 8 for n, _ in fake.attempts))
        self.assertGreaterEqual(len(fake.attempts), 3)

    def test_lone_statement_retries_once_with_backoff(self):
        config = Config()
        config.counterapi_namespace = ""  # hermetic: no real CounterAPI pull
        config.db_flush_seconds = 0
        config.turso_url = "turso://example.turso.io"
        config.turso_token = "test-token"
        db = Database(config)
        calls = [0]

        def fail_once(statements):
            calls[0] += 1
            return (TimeoutError("timed out") if calls[0] == 1
                    else None)

        fake = FakePipelineTurso(fail_once)
        db.turso = fake
        db._retry_delays = (0.0,)
        db.batch([("INSERT INTO t VALUES (?)", [1])])
        self.assertEqual(calls[0], 2)
        self.assertEqual(len(fake.committed), 1)


if __name__ == "__main__":
    unittest.main()
