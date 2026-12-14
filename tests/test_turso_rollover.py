"""Turso multi-account rollover tests (TURSO_ROLLOVER=1 only).

Primary first; on quota/limit errors reads+writes switch to the
next account, schema is created there, buffered rows retry there,
and the active account persists across restarts."""
import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index.config import Config, parse_secondary_turso_accounts
from forum_index.db import Database


class FakeAccount:
    """One fake Turso account: records pipelines, can fail by rule."""

    def __init__(self, name, fail=None):
        self.name = name
        self.token = f"token-{name}"
        self.fail = fail
        self.committed = []      # (sql, args) that succeeded
        self.attempts = 0
        self.state = {}          # scrape_state key -> value

    def pipeline(self, statements):
        self.attempts += 1
        if self.fail is not None:
            error = self.fail(statements)
            if error is not None:
                raise error
        results = []
        for sql, args in statements:
            self.committed.append((sql, list(args)))
            if sql.startswith("PRAGMA table_info"):
                results.append([{"name": "body_bbcode"}])
            elif "FROM scrape_state" in sql and "IN (" in sql:
                results.append([
                    {"key": key, "value": self.state[key]}
                    for key in args if key in self.state])
            elif "FROM scrape_state" in sql:
                key = args[0]
                results.append([{"value": self.state[key]}]
                               if key in self.state else [])
            elif "INSERT INTO scrape_state" in sql and len(args) == 9:
                for i in range(0, 9, 3):
                    self.state[args[i]] = args[i + 1]
                results.append([])
            elif "INSERT INTO scrape_state" in sql and len(args) == 3:
                self.state[args[0]] = args[1]
                results.append([])
            elif "COUNT(*)" in sql:
                results.append([{"n": 5}])
            else:
                results.append([])
        return results

    def sql_seen(self, fragment):
        return any(fragment in sql for sql, _ in self.committed)


def quota(statements):
    return RuntimeError(
        "Turso HTTP 403: storage limit exceeded for this database")


def make_db(tmp, fakes, rollover=True, flush_seconds=0):
    config = Config()
    config.counterapi_namespace = ""  # hermetic: no real CounterAPI pull
    config.turso_secondaries_only = False
    config.turso_url = "turso://primary.turso.io"
    config.turso_token = "token-primary"
    config.turso_rollover = rollover
    config.secondary_turso_accounts = ";".join(
        f"turso://{fake.name}.turso.io;{fake.token}"
        for fake in fakes[1:])
    config.database_path = os.path.join(tmp, "test.db")
    config.db_flush_seconds = flush_seconds
    config.posts_count_refresh_seconds = 0  # no background counts
    db = Database(config)
    db._turso_clients = list(fakes)
    db.turso = fakes[db._turso_active_index]
    db._retry_delays = (0.0, 0.0)
    return db


def post(pid=1):
    return {"id": pid, "topic_id": 100, "category_id": 7,
            "author": "alice", "body_text": f"post {pid}",
            "body_bbcode": "", "created_at": "2026-12-13 10:00:00",
            "position": pid}


class ParseTests(unittest.TestCase):
    def test_pairs_trimmed(self):
        self.assertEqual(
            parse_secondary_turso_accounts(
                " turso://a.turso.io ; tok-a ;turso://b.turso.io; tok-b "),
            [("turso://a.turso.io", "tok-a"),
             ("turso://b.turso.io", "tok-b")])

    def test_incomplete_and_empty_ignored(self):
        self.assertEqual(parse_secondary_turso_accounts(""), [])
        self.assertEqual(parse_secondary_turso_accounts(None), [])
        self.assertEqual(
            parse_secondary_turso_accounts("turso://a.turso.io;"),
            [])
        self.assertEqual(
            parse_secondary_turso_accounts(
                "turso://a.turso.io;tok;turso://orphan.turso.io"),
            [("turso://a.turso.io", "tok")])

    def test_rollover_off_ignores_secondaries(self):
        config = Config()
        config.counterapi_namespace = ""  # hermetic: no real CounterAPI pull
        config.turso_secondaries_only = False
        config.turso_url = "turso://primary.turso.io"
        config.turso_token = "tok"
        config.secondary_turso_accounts = "turso://b.turso.io;tok-b"
        config.turso_rollover = False
        self.assertEqual(config.turso_accounts,
                         [("turso://primary.turso.io", "tok")])
        config.turso_rollover = True
        self.assertEqual(len(config.turso_accounts), 2)


class LimitDetectionTests(unittest.TestCase):
    def test_limit_errors(self):
        for message in (
                "Turso HTTP 429: too many requests",
                "Turso HTTP 403: storage limit exceeded",
                "Turso SQL error: quota exceeded",
                "rows written limit reached",
                "monthly request limit exceeded",
                "database is full",
                "Turso HTTP 403: plan limit for rows read",
                # Live quota block 2026-12-14 (rows-read exhausted):
                "Turso SQL error: Operation was blocked: SQL read "
                "operations are forbidden (reads are blocked, do "
                "you need to upgrade your plan?)",
                "Turso SQL error: Operation was blocked: SQL write "
                "operations are forbidden (writes are blocked, do "
                "you need to upgrade your plan?)"):
            self.assertTrue(
                Database._is_turso_limit_error(RuntimeError(message)),
                message)

    def test_non_limit_errors_do_not_switch(self):
        for message in (
                "Turso HTTP 403: unauthorized",
                "Turso HTTP 401: invalid token",
                "Turso SQL error: no such table: posts",
                "Turso SQL error: near \"limit\": syntax error",
                "The read operation timed out"):
            self.assertFalse(
                Database._is_turso_limit_error(RuntimeError(message)),
                message)


class RolloverTests(unittest.TestCase):
    def test_write_switches_creates_schema_and_persists(self):
        with tempfile.TemporaryDirectory() as tmp:
            primary = FakeAccount("primary", fail=quota)
            secondary = FakeAccount("second")
            db = make_db(tmp, [primary, secondary])
            try:
                db.upsert_posts([post(1)])
                # Committed to the secondary, schema created there.
                self.assertTrue(secondary.sql_seen("INSERT INTO posts"))
                self.assertTrue(
                    secondary.sql_seen("CREATE TABLE IF NOT EXISTS posts"))
                stats = db.rollover_stats()
                self.assertTrue(stats["enabled"])
                self.assertEqual(stats["active_account"], 2)
                self.assertEqual(stats["total_accounts"], 2)
                self.assertIn("account 1 limit", stats["switch_reason"])
                self.assertTrue(stats["switched_at"])
                # Marker in the new DB + local state file.
                self.assertEqual(
                    secondary.state["turso_rollover_active_index"], "1")
                state_file = os.path.join(
                    tmp, "test.db.turso-rollover.json")
                with open(state_file, encoding="utf-8") as handle:
                    self.assertEqual(json.load(handle)["active_index"], 1)
                # Tokens never leak into admin stats.
                self.assertNotIn("token-", json.dumps(stats))
            finally:
                db.close()

    def test_read_switches(self):
        with tempfile.TemporaryDirectory() as tmp:
            primary = FakeAccount("primary", fail=quota)
            secondary = FakeAccount("second")
            db = make_db(tmp, [primary, secondary])
            try:
                rows = db.query("SELECT COUNT(*) AS n FROM posts")
                self.assertEqual(rows[0]["n"], 5)
                self.assertEqual(db.rollover_stats()["active_account"], 2)
            finally:
                db.close()

    def test_buffered_rows_never_lost(self):
        with tempfile.TemporaryDirectory() as tmp:
            primary = FakeAccount("primary", fail=quota)
            secondary = FakeAccount("second")
            db = make_db(tmp, [primary, secondary], flush_seconds=60)
            try:
                db.upsert_posts([post(1), post(2)])
                db.set_state("topic_page:100", "done")
                db.flush_buffer(reason="test")
                self.assertEqual(db.buffer_stats()["buffered_total"], 0)
                self.assertTrue(secondary.sql_seen("INSERT INTO posts"))
                self.assertEqual(
                    secondary.state.get("topic_page:100"), "done")
            finally:
                db.close()

    def test_rollover_off_never_switches(self):
        with tempfile.TemporaryDirectory() as tmp:
            primary = FakeAccount("primary", fail=quota)
            secondary = FakeAccount("second")
            db = make_db(tmp, [primary, secondary], rollover=False)
            # Rollover off: only the primary client exists.
            db._turso_clients = [primary]
            db.turso = primary
            try:
                with self.assertRaises(RuntimeError):
                    db.upsert_posts([post(1)])
                self.assertEqual(secondary.attempts, 0)
                self.assertEqual(db.rollover_stats()["total_accounts"], 1)
                self.assertFalse(db.rollover_stats()["enabled"])
            finally:
                db.close()

    def test_bad_candidate_skipped(self):
        with tempfile.TemporaryDirectory() as tmp:
            primary = FakeAccount("primary", fail=quota)
            bad = FakeAccount(
                "bad", fail=lambda stmts: RuntimeError(
                    "Turso HTTP 403: unauthorized"))
            third = FakeAccount("third")
            db = make_db(tmp, [primary, bad, third])
            try:
                db.upsert_posts([post(1)])
                self.assertEqual(db.rollover_stats()["active_account"], 3)
                self.assertTrue(third.sql_seen("INSERT INTO posts"))
            finally:
                db.close()

    def test_all_accounts_exhausted_keeps_buffer(self):
        with tempfile.TemporaryDirectory() as tmp:
            primary = FakeAccount("primary", fail=quota)
            secondary = FakeAccount("second", fail=quota)
            db = make_db(tmp, [primary, secondary], flush_seconds=60)
            try:
                db.upsert_posts([post(1)])
                with self.assertRaises(RuntimeError):
                    db.flush_buffer(reason="test")
                self.assertEqual(db.buffer_stats()["buffered_posts"], 1)
                self.assertTrue(
                    db.rollover_stats()["last_switch_error"])
            finally:
                # Shutdown flush still cannot commit anywhere.
                with self.assertRaises(RuntimeError):
                    db.close()

    def test_restart_resumes_from_state_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            primary = FakeAccount("primary", fail=quota)
            secondary = FakeAccount("second")
            db = make_db(tmp, [primary, secondary])
            db.upsert_posts([post(1)])
            db.close()
            primary2 = FakeAccount("primary")
            secondary2 = FakeAccount("second")
            reopened = make_db(tmp, [primary2, secondary2])
            try:
                self.assertEqual(
                    reopened.rollover_stats()["active_account"], 2)
                self.assertIs(reopened.turso, secondary2)
                self.assertIn("account 1 limit",
                              reopened.rollover_stats()["switch_reason"])
            finally:
                reopened.close()

    def test_restart_resumes_from_db_marker(self):
        with tempfile.TemporaryDirectory() as tmp:
            primary = FakeAccount("primary", fail=quota)
            secondary = FakeAccount("second")
            secondary.state["turso_rollover_active_index"] = "1"
            secondary.state["turso_rollover_switch_reason"] = \
                "account 1 limit: storage"
            db = make_db(tmp, [primary, secondary])
            try:
                db.init_schema()
                self.assertEqual(db.rollover_stats()["active_account"], 2)
                self.assertIs(db.turso, secondary)
            finally:
                db.close()


if __name__ == "__main__":
    unittest.main()
