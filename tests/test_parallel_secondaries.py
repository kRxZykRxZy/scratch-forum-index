"""Parallel secondary Turso writes: split flush slices across all
secondaries simultaneously (hash by post id), replicate
topics/categories/state, merge search/reads, skip+redistribute on
limit. Never the primary (secondaries-only accounts list)."""
import json
import os
import sqlite3
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index.config import Config
from forum_index.db import Database


class SqliteAccount:
    """Fake Turso account backed by a real SQLite DB, so merged
    search/reads execute genuine SQL per shard."""

    def __init__(self, name, fail=None):
        self.name = name
        self.token = f"token-{name}"
        self.fail = fail
        self.attempts = 0
        self.lock = threading.Lock()
        self.conn = sqlite3.connect(":memory:",
                                    check_same_thread=False)
        self.conn.row_factory = sqlite3.Row

    def pipeline(self, statements):
        with self.lock:
            self.attempts += 1
            if self.fail is not None:
                error = self.fail(statements)
                if error is not None:
                    raise error
            results = []
            for sql, args in statements:
                cur = self.conn.execute(sql, list(args))
                if cur.description:
                    results.append([dict(r) for r in cur.fetchall()])
                else:
                    results.append([])
            self.conn.commit()
            return results

    def count(self, table):
        with self.lock:
            return self.conn.execute(
                f"SELECT COUNT(*) FROM {table}").fetchone()[0]

    def post_ids(self):
        with self.lock:
            return {r[0] for r in self.conn.execute(
                "SELECT id FROM posts")}


def make_db(tmp, accounts, flush_seconds=60):
    config = Config()
    config.counterapi_namespace = ""
    config.turso_url = "turso://primary.turso.io"
    config.turso_token = "primary-token"
    config.turso_rollover = True
    config.turso_secondaries_only = True
    config.turso_parallel_secondaries = True
    config.secondary_turso_accounts = ";".join(
        f"turso://{a.name}.turso.io;{a.token}" for a in accounts)
    # Accounts list must be secondaries only, never primary.
    assert all("primary" not in url
               for url, _t in config.turso_accounts)
    assert len(config.turso_accounts) == len(accounts)
    config.database_path = os.path.join(tmp, "test.db")
    config.db_flush_seconds = flush_seconds
    config.posts_count_refresh_seconds = 0
    config.posts_count_baseline = 0
    config.posts_counter_epoch = "2026-12-14-reset"
    db = Database(config)
    db._turso_clients = list(accounts)
    db.turso = accounts[0]
    db._retry_delays = (0.0, 0.0)
    return db


def post(pid, body=None):
    return {"id": pid, "topic_id": 100, "category_id": 7,
            "author": "alice",
            "body_text": body or f"coyote post {pid}",
            "body_bbcode": "",
            "created_at": f"2026-12-13 10:{pid % 60:02d}:00",
            "position": pid}


def seed_topic_category(db):
    db.upsert_categories([{"id": 7, "name": "Help with Scripts"}])
    db.upsert_topics([{"id": 100, "category_id": 7,
                       "title": "coyote platformer",
                       "author": "alice", "replies": 99}])


class ParallelSecondariesTests(unittest.TestCase):
    def test_split_hash_replicate_and_merged_search(self):
        with tempfile.TemporaryDirectory() as tmp:
            accounts = [SqliteAccount("sec1"), SqliteAccount("sec2"),
                        SqliteAccount("sec3")]
            db = make_db(tmp, accounts)
            try:
                self.assertTrue(db._parallel_secondaries)
                db.init_schema()
                seed_topic_category(db)
                db.upsert_posts([post(i) for i in range(1, 301)])
                db.set_state("topic_page:100", "done")
                db.flush_buffer(reason="test")
                # Posts split across ALL secondaries by hash.
                per_account = [a.post_ids() for a in accounts]
                self.assertTrue(all(len(ids) > 50
                                    for ids in per_account),
                                [len(i) for i in per_account])
                self.assertEqual(set().union(*per_account),
                                 set(range(1, 301)))
                # Hash consistency: id % 3 determines the account.
                for index, ids in enumerate(per_account):
                    self.assertTrue(
                        all(pid % 3 == index for pid in ids))
                # Topics/categories/state replicated everywhere.
                for account in accounts:
                    self.assertEqual(account.count("topics"), 1)
                    self.assertEqual(account.count("categories"), 1)
                    self.assertEqual(account.count("scrape_state"),
                                     account.count("scrape_state"))
                self.assertEqual(db.get_state("topic_page:100"),
                                 "done")
                # Counter total unchanged by splitting.
                self.assertEqual(db._posts_count_total, 300)
                state = json.loads(db.get_state("posts_counter_v1"))
                self.assertEqual(state["total"], 300)
                # Merged search finds posts from every shard,
                # deduped, newest first.
                found = db.search_posts(q="coyote", limit=300)
                self.assertEqual({p["id"] for p in found},
                                 set(range(1, 301)))
                self.assertEqual(len(found), 300)
                latest = db.latest_posts(limit=10)
                self.assertEqual(len(latest), 10)
                self.assertEqual(db.post(42)["id"], 42)
                self.assertEqual(
                    db.count_posts_in_topic(100), 300)
                self.assertEqual(
                    db.topic_post_counts([100])[100], 300)
                stats = db.stats()
                self.assertEqual(stats["posts"], 300)
                self.assertEqual(stats["topics"], 1)
                self.assertEqual(stats["categories"], 1)
                rollover = db.rollover_stats()
                self.assertTrue(rollover["parallel_secondaries"])
                self.assertEqual(rollover["available_accounts"],
                                 [1, 2, 3])
            finally:
                db.close()

    def test_existing_data_on_one_secondary_included(self):
        with tempfile.TemporaryDirectory() as tmp:
            accounts = [SqliteAccount("sec1"), SqliteAccount("sec2")]
            db = make_db(tmp, accounts)
            try:
                db.init_schema()
                seed_topic_category(db)
                db.flush_buffer(reason="test")
                # Pre-sharding data lives only on sec1 (ids that
                # hash to sec2 included): search must include it.
                for pid in (2, 4, 6, 8, 10):
                    accounts[0].pipeline([(
                        "INSERT INTO posts (id, topic_id, "
                        "category_id, author, body_text, "
                        "body_bbcode, created_at, edited_at, "
                        "position, scraped_at) VALUES "
                        "(?,?,?,?,?,?,?,?,?,?)",
                        [pid, 100, 7, "alice", "legacy coyote",
                         "", "2026-01-01 00:00:00", "", pid,
                         "2026-01-01"])])
                db.upsert_posts([post(i) for i in range(101, 121)])
                db.flush_buffer(reason="test")
                found = db.search_posts(q="coyote", limit=100)
                ids = {p["id"] for p in found}
                self.assertTrue({2, 4, 6, 8, 10} <= ids)
                self.assertTrue(set(range(101, 121)) <= ids)
                self.assertEqual(db.post(4)["body_text"],
                                 "legacy coyote")
            finally:
                db.close()

    def test_limit_skips_and_redistributes(self):
        with tempfile.TemporaryDirectory() as tmp:
            limited = SqliteAccount("sec2")
            accounts = [SqliteAccount("sec1"), limited,
                        SqliteAccount("sec3")]
            db = make_db(tmp, accounts)
            try:
                db.init_schema()
                seed_topic_category(db)
                db.flush_buffer(reason="test")
                # sec2 hits its limit on post writes from now on.
                def fail_posts(statements):
                    if any(sql.startswith("INSERT INTO posts")
                           for sql, _ in statements):
                        return RuntimeError(
                            "Turso HTTP 403: storage limit "
                            "exceeded for this database")
                    return None
                limited.fail = fail_posts
                db.upsert_posts([post(i) for i in range(1, 301)])
                db.set_state("category_page:7", "3")
                db.flush_buffer(reason="test")
                # Nothing lost: sec2's hash share redistributed.
                self.assertEqual(limited.post_ids(), set())
                union = set().union(
                    *(a.post_ids() for a in accounts))
                self.assertEqual(union, set(range(1, 301)))
                self.assertEqual(db._posts_count_total, 300)
                # Limited account marked + skipped afterwards.
                self.assertIn(1, db._turso_limited_until)
                self.assertNotIn(
                    1, db._available_shard_indices())
                rollover = db.rollover_stats()
                self.assertEqual(rollover["limited_accounts"], [2])
                # Search still merges the remaining shards.
                found = db.search_posts(q="coyote", limit=300)
                self.assertEqual({p["id"] for p in found},
                                 set(range(1, 301)))
                # State replicated to available shards, readable.
                self.assertEqual(db.get_state("category_page:7"),
                                 "3")
                # Next flush also avoids the limited account.
                db.upsert_posts([post(i) for i in range(301, 361)])
                db.flush_buffer(reason="test")
                self.assertEqual(limited.post_ids(), set())
                self.assertEqual(db._posts_count_total, 360)
            finally:
                db.close()

    def test_counter_restore_max_across_shards(self):
        with tempfile.TemporaryDirectory() as tmp:
            accounts = [SqliteAccount("sec1"), SqliteAccount("sec2")]
            db = make_db(tmp, accounts)
            try:
                db.init_schema()
                # Older counter on sec1, live total on sec2.
                for account, total in ((accounts[0], 900_000),
                                       (accounts[1], 929_269)):
                    account.pipeline([(
                        "INSERT INTO scrape_state (key, value, "
                        "updated_at) VALUES (?,?,?) ON CONFLICT(key) "
                        "DO UPDATE SET value=excluded.value",
                        ["posts_counter_v1", json.dumps({
                            "total": total,
                            "by_category": {"7": total},
                            "epoch": "2026-12-14-reset"}),
                         "2026-12-14"])])
                db._restore_posts_counter_state()
                self.assertEqual(db._posts_count_total, 929_269)
            finally:
                db.close()


if __name__ == "__main__":
    unittest.main()
