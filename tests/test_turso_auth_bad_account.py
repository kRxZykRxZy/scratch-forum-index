"""Bad Turso URL/token pair handling (live 2026-12-14).

HTTP 404 {"error":"auth role not found: <uuid>"} crash-looped
scraper_ui init_schema in Docker. A bad pair must be marked,
skipped, and the next account tried -- at startup and on writes.
Malformed env pairs are validated/dropped with warnings.
"""
import os
import sqlite3
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index.config import (Config, parse_secondary_turso_accounts,
                                validate_turso_pair)
from forum_index.db import Database

AUTH_404 = RuntimeError(
    'Turso HTTP 404: {"error":"auth role not found: '
    'bf2a00ee-94f4-4b11-a639-1416ef4ce99e"}')


def auth_fail(statements):
    return AUTH_404


class SqliteAccount:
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

    def post_ids(self):
        with self.lock:
            try:
                return {r[0] for r in self.conn.execute(
                    "SELECT id FROM posts")}
            except sqlite3.OperationalError:
                return set()  # bad account: schema never created


def make_db(tmp, accounts, parallel=True):
    config = Config()
    config.jsonpad_token = ""
    config.turso_url = "turso://primary.turso.io"
    config.turso_token = "tok-primary"
    config.turso_rollover = True
    config.turso_secondaries_only = parallel
    config.turso_parallel_secondaries = parallel
    config.secondary_turso_accounts = ";".join(
        f"turso://{a.name}.turso.io;{a.token}"
        for a in (accounts if parallel else accounts[1:]))
    config.database_path = os.path.join(tmp, "test.db")
    config.db_flush_seconds = 60
    config.posts_count_refresh_seconds = 0
    config.posts_count_baseline = 0
    config.posts_counter_epoch = "2026-12-14-reset"
    db = Database(config)
    db._turso_clients = list(accounts)
    db.turso = accounts[0]
    db._turso_active_index = 0
    db._retry_delays = (0.0, 0.0)
    return db


def post(pid):
    return {"id": pid, "topic_id": 100, "category_id": 7,
            "author": "alice", "body_text": f"post {pid}",
            "body_bbcode": "", "created_at": "2026-12-13 10:00:00",
            "position": pid}


class EnvPairValidationTests(unittest.TestCase):
    def test_swapped_pair_swapped_back(self):
        self.assertEqual(
            parse_secondary_turso_accounts(
                "tok-a;turso://a.turso.io"),
            [("turso://a.turso.io", "tok-a")])

    def test_malformed_and_duplicate_dropped(self):
        self.assertEqual(
            parse_secondary_turso_accounts(
                "not-a-url;tok-x;"
                "turso://a.turso.io;tok-a;"
                "turso://a.turso.io;tok-again;"
                "turso://b.turso.io;https://not-a-token.example"),
            [("turso://a.turso.io", "tok-a")])

    def test_validate_pair(self):
        self.assertEqual(
            validate_turso_pair("libsql://a.turso.io", "tok"), "")
        self.assertTrue(validate_turso_pair("a.turso.io", "tok"))
        self.assertTrue(
            validate_turso_pair("turso://a.turso.io", ""))

    def test_secondaries_only_empty_warns(self):
        config = Config()
        config.turso_url = "turso://primary.turso.io"
        config.turso_token = "tok"
        config.turso_rollover = True
        config.turso_secondaries_only = True
        config.secondary_turso_accounts = ""
        warnings = config.turso_env_warnings()
        self.assertTrue(any("SECONDARY_TURSO_ACCOUNTS" in w
                            for w in warnings), warnings)
        # Falls back to primary rather than no accounts at all.
        self.assertEqual(len(config.turso_accounts), 1)


class AuthErrorDetectionTests(unittest.TestCase):
    def test_auth_role_not_found_is_account_error_not_limit(self):
        self.assertTrue(Database._is_turso_auth_error(AUTH_404))
        self.assertTrue(Database._is_turso_account_error(AUTH_404))
        self.assertFalse(Database._is_turso_limit_error(AUTH_404))
        for msg in ("Turso HTTP 401: unauthorized",
                    "Turso HTTP 403: unauthorized",
                    "invalid token"):
            self.assertTrue(Database._is_turso_account_error(
                RuntimeError(msg)), msg)
        self.assertFalse(Database._is_turso_account_error(
            RuntimeError("Turso SQL error: no such table: posts")))


class BadSecondaryTests(unittest.TestCase):
    def test_parallel_init_skips_bad_secondary(self):
        with tempfile.TemporaryDirectory() as tmp:
            bad = SqliteAccount("bad", fail=auth_fail)
            accounts = [bad, SqliteAccount("sec2"),
                        SqliteAccount("sec3")]
            db = make_db(tmp, accounts)
            try:
                db.init_schema()  # must not raise / crash-loop
                self.assertIn(0, db._turso_limited_until)
                self.assertNotIn(0, db._available_shard_indices())
                stats = db.rollover_stats()
                self.assertEqual(stats["unusable_accounts"], [1])
                self.assertIn("auth role not found",
                              stats["account_errors"]["1"])
                self.assertNotIn("token-", str(stats))
                # Writes redistribute to the good secondaries.
                db.upsert_posts([post(i) for i in range(1, 121)])
                db.flush_buffer(reason="test")
                union = set().union(
                    *(a.post_ids() for a in accounts))
                self.assertEqual(union, set(range(1, 121)))
                self.assertEqual(bad.post_ids(), set())
                self.assertEqual(
                    {p["id"] for p in db.search_posts(
                        q="post", limit=200)},
                    set(range(1, 121)))
            finally:
                db.close()

    def test_parallel_write_auth_redistributes(self):
        with tempfile.TemporaryDirectory() as tmp:
            accounts = [SqliteAccount("sec1"),
                        SqliteAccount("sec2"),
                        SqliteAccount("sec3")]
            db = make_db(tmp, accounts)
            try:
                db.init_schema()
                db.flush_buffer(reason="test")

                def fail_posts(statements):
                    if any(sql.startswith("INSERT INTO posts")
                           for sql, _ in statements):
                        return AUTH_404
                    return None
                accounts[1].fail = fail_posts
                db.upsert_posts([post(i) for i in range(1, 301)])
                db.flush_buffer(reason="test")
                union = set().union(
                    *(a.post_ids() for a in accounts))
                self.assertEqual(union, set(range(1, 301)))
                self.assertIn(1, db._turso_limited_until)
            finally:
                db.close()

    def test_rollover_init_switches_off_bad_primary(self):
        with tempfile.TemporaryDirectory() as tmp:
            primary = SqliteAccount("primary", fail=auth_fail)
            secondary = SqliteAccount("second")
            db = make_db(tmp, [primary, secondary], parallel=False)
            try:
                db.init_schema()
                self.assertEqual(db.rollover_stats()["active_account"], 2)
                self.assertIn(0, db._turso_limited_until)
                db.upsert_posts([post(1)])
                db.flush_buffer(reason="test")
                self.assertEqual(secondary.post_ids(), {1})
            finally:
                db.close()

    def test_all_bad_raises_clear_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            accounts = [SqliteAccount("bad1", fail=auth_fail),
                        SqliteAccount("bad2", fail=auth_fail)]
            db = make_db(tmp, accounts)
            try:
                with self.assertRaises(RuntimeError) as ctx:
                    db.init_schema()
                self.assertIn("SECONDARY_TURSO_ACCOUNTS",
                              str(ctx.exception))
                self.assertIn("auth role not found",
                              str(ctx.exception))
            finally:
                db.close()

    def test_single_bad_account_clear_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = make_db(tmp, [SqliteAccount("only", fail=auth_fail)],
                         parallel=False)
            db._turso_clients = db._turso_clients[:1]
            try:
                with self.assertRaises(RuntimeError) as ctx:
                    db.init_schema()
                self.assertIn("no usable account remains",
                              str(ctx.exception))
            finally:
                db.close()


if __name__ == "__main__":
    unittest.main()
