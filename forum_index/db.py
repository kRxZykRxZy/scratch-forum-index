"""Database layer: Turso (libSQL over HTTP) or local SQLite fallback.

Turso is spoken to via its SQL-over-HTTP pipeline endpoint
(POST /v2/pipeline) using only the standard library, so the app has
zero third-party dependencies and stays tiny on Render's free tier
(512 MB RAM / 0.1 CPU).

Concurrent writes: libSQL/Turso accepts concurrent write transactions,
so batch upserts are sent as several pipelines in parallel. A global
semaphore (WRITE_CONCURRENCY, default 4) caps in-flight pipelines no
matter how many scraper writer threads submit work, which keeps RAM
and Turso load bounded. Upserts are multi-row INSERT ... ON CONFLICT
statements (WRITE_BATCH_ROWS rows each), so a 20-post page is ONE
statement in ONE pipeline instead of 20 statements. Local SQLite is
single-writer and stays serialised behind a lock.

Set TURSO_DATABASE_URL (libsql://... or https://...) and
TURSO_AUTH_TOKEN to use Turso. Leave them unset for a local SQLite
file at DATABASE_PATH (default data/forum-index.db).
"""
from __future__ import annotations

import concurrent.futures
import json
import os
import sqlite3
import threading
import urllib.error
import urllib.request
from datetime import datetime, timezone
from typing import Any, Iterable, Sequence

from .config import CONFIG

SCHEMA = [
    """
    CREATE TABLE IF NOT EXISTS categories (
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL,
        description TEXT DEFAULT '',
        group_name TEXT DEFAULT '',
        topic_count INTEGER DEFAULT 0,
        post_count INTEGER DEFAULT 0,
        last_post_at TEXT DEFAULT '',
        last_post_by TEXT DEFAULT '',
        updated_at TEXT DEFAULT ''
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS topics (
        id INTEGER PRIMARY KEY,
        category_id INTEGER DEFAULT 0,
        title TEXT NOT NULL DEFAULT '',
        author TEXT DEFAULT '',
        replies INTEGER DEFAULT 0,
        views INTEGER DEFAULT 0,
        sticky INTEGER DEFAULT 0,
        closed INTEGER DEFAULT 0,
        last_post_at TEXT DEFAULT '',
        last_post_by TEXT DEFAULT '',
        scraped_at TEXT DEFAULT ''
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS posts (
        id INTEGER PRIMARY KEY,
        topic_id INTEGER NOT NULL DEFAULT 0,
        category_id INTEGER DEFAULT 0,
        author TEXT DEFAULT '',
        body_text TEXT DEFAULT '',
        body_bbcode TEXT DEFAULT '',
        created_at TEXT DEFAULT '',
        edited_at TEXT DEFAULT '',
        position INTEGER DEFAULT 0,
        scraped_at TEXT DEFAULT ''
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_posts_created ON posts(created_at DESC, id DESC)",
    "CREATE INDEX IF NOT EXISTS idx_posts_topic ON posts(topic_id, position, id)",
    "CREATE INDEX IF NOT EXISTS idx_posts_author ON posts(author)",
    "CREATE INDEX IF NOT EXISTS idx_topics_category ON topics(category_id, last_post_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_topics_title ON topics(title)",
    "CREATE INDEX IF NOT EXISTS idx_posts_author_created ON posts(author, created_at DESC, id DESC)",
    "CREATE INDEX IF NOT EXISTS idx_posts_category_created ON posts(category_id, created_at DESC, id DESC)",
    "CREATE INDEX IF NOT EXISTS idx_topics_last_post ON topics(last_post_at DESC, id DESC)",
    "CREATE INDEX IF NOT EXISTS idx_topics_category_sticky ON topics(category_id, sticky DESC, last_post_at DESC, id DESC)",
    """
    CREATE TABLE IF NOT EXISTS scrape_state (
        key TEXT PRIMARY KEY,
        value TEXT DEFAULT '',
        updated_at TEXT DEFAULT ''
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS scrape_runs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        started_at TEXT DEFAULT '',
        finished_at TEXT DEFAULT '',
        mode TEXT DEFAULT '',
        pages INTEGER DEFAULT 0,
        topics INTEGER DEFAULT 0,
        posts INTEGER DEFAULT 0,
        errors INTEGER DEFAULT 0,
        note TEXT DEFAULT ''
    )
    """,
]


def utcnow() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


# --------------------------------------------------------------------------
# Turso HTTP client
# --------------------------------------------------------------------------

def _typed_arg(value: Any) -> dict:
    if value is None:
        return {"type": "null"}
    if isinstance(value, bool):
        return {"type": "integer", "value": str(int(value))}
    if isinstance(value, int):
        return {"type": "integer", "value": str(value)}
    if isinstance(value, float):
        return {"type": "float", "value": repr(value)}
    return {"type": "text", "value": str(value)}


def _untyped(cell: dict) -> Any:
    kind = cell.get("type")
    if kind == "null":
        return None
    value = cell.get("value")
    if kind == "integer":
        try:
            return int(value)
        except (TypeError, ValueError):
            return value
    if kind == "float":
        try:
            return float(value)
        except (TypeError, ValueError):
            return value
    return value


class TursoClient:
    """Minimal libSQL Hrana-over-HTTP client (stdlib only)."""

    def __init__(self, url: str, token: str):
        base = url.strip().rstrip("/")
        for scheme in ("libsql://", "turso://", "wss://", "ws://"):
            if base.startswith(scheme):
                base = "https://" + base[len(scheme):]
                break
        self.base = base
        self.token = token

    def pipeline(self, statements: Sequence[tuple[str, Sequence[Any]]]) -> list[list[dict]]:
        """Run statements in one pipeline; return rows (list of dicts) per statement."""
        requests = [
            {
                "type": "execute",
                "stmt": {"sql": sql, "args": [_typed_arg(a) for a in args]},
            }
            for sql, args in statements
        ]
        requests.append({"type": "close"})
        body = json.dumps({"requests": requests}).encode()
        req = urllib.request.Request(
            f"{self.base}/v2/pipeline",
            data=body,
            headers={
                "Authorization": f"Bearer {self.token}",
                "Content-Type": "application/json",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                payload = json.loads(resp.read().decode())
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode(errors="replace")[:500]
            raise RuntimeError(f"Turso HTTP {exc.code}: {detail}") from exc

        results: list[list[dict]] = []
        for item in payload.get("results", []):
            if item.get("type") == "error":
                err = item.get("error") or {}
                raise RuntimeError(f"Turso SQL error: {err.get('message', err)}")
            result = item.get("response", {}).get("result") or {}
            cols = [c.get("name") for c in result.get("cols", [])]
            rows = [
                {cols[i]: _untyped(cell) for i, cell in enumerate(row)}
                for row in result.get("rows", [])
            ]
            results.append(rows)
        # The trailing "close" produces no result entry on some versions.
        while len(results) < len(statements):
            results.append([])
        return results


# --------------------------------------------------------------------------
# Unified database
# --------------------------------------------------------------------------

class Database:
    def __init__(self, config=CONFIG):
        self.config = config
        self._lock = threading.Lock()
        self.turso: TursoClient | None = None
        self._sqlite: sqlite3.Connection | None = None
        # Concurrent-write budget. getattr keeps old Config-like test
        # doubles working.
        self.write_concurrency = max(
            1, min(int(getattr(config, "write_concurrency", 4) or 4), 16))
        self.write_batch_rows = max(
            1, min(int(getattr(config, "write_batch_rows", 50) or 50), 100))
        # Caps simultaneous Turso pipelines across ALL caller threads
        # (scraper writers + batch chunking + web reads of writes).
        self._pipeline_semaphore = threading.BoundedSemaphore(
            self.write_concurrency)
        if config.using_turso:
            self.turso = TursoClient(config.turso_url, config.turso_token)
            self.backend = "turso"
        else:
            path = config.database_path
            directory = os.path.dirname(os.path.abspath(path))
            os.makedirs(directory, exist_ok=True)
            self._sqlite = sqlite3.connect(path, check_same_thread=False)
            self._sqlite.row_factory = sqlite3.Row
            self._sqlite.execute("PRAGMA journal_mode=WAL")
            self._sqlite.execute("PRAGMA synchronous=NORMAL")
            self.backend = f"sqlite:{path}"

    @property
    def is_turso(self) -> bool:
        return self.turso is not None

    @property
    def effective_write_concurrency(self) -> int:
        """SQLite is single-writer; only Turso writes run in parallel."""
        return self.write_concurrency if self.turso else 1

    def _pipeline(self, statements):
        """One Turso pipeline, counted against the concurrency budget."""
        with self._pipeline_semaphore:
            return self.turso.pipeline(statements)

    # -- low level ------------------------------------------------------
    def query(self, sql: str, args: Sequence[Any] = ()) -> list[dict]:
        if self.turso:
            # Reads do not consume the write budget.
            return self.turso.pipeline([(sql, list(args))])[0]
        with self._lock:
            cur = self._sqlite.execute(sql, list(args))
            return [dict(row) for row in cur.fetchall()]

    def query_many(self, queries: Sequence[tuple[str, Sequence[Any]]]
                   ) -> list[list[dict]]:
        """Several reads in ONE Turso pipeline (one round-trip)."""
        if self.turso:
            return self.turso.pipeline(
                [(sql, list(args)) for sql, args in queries])
        return [self.query(sql, args) for sql, args in queries]

    def execute(self, sql: str, args: Sequence[Any] = ()) -> None:
        self.batch([(sql, list(args))])

    def batch(self, statements: Sequence[tuple[str, Sequence[Any]]]) -> None:
        """Batch writes with concurrent Turso pipelines.

        Statements are chunked (25/pipeline, modest request bodies) and
        the chunks are sent in parallel, bounded by the global pipeline
        semaphore. If one chunk fails the others may already have
        committed; every write here is an idempotent upsert and the
        scraper only checkpoints after batch() returns, so a retry is
        safe. SQLite runs one serialised transaction instead.
        """
        if not statements:
            return
        if self.turso:
            chunks = [
                [(sql, list(args)) for sql, args in statements[i:i + 25]]
                for i in range(0, len(statements), 25)
            ]
            if len(chunks) == 1:
                self._pipeline(chunks[0])
                return
            workers = min(self.write_concurrency, len(chunks))
            with concurrent.futures.ThreadPoolExecutor(
                    max_workers=workers,
                    thread_name_prefix="turso-write") as pool:
                futures = [pool.submit(self._pipeline, chunk)
                           for chunk in chunks]
                for future in concurrent.futures.as_completed(futures):
                    future.result()  # raise first failure; rest drained
            return
        with self._lock:
            try:
                self._sqlite.execute("BEGIN")
                for sql, args in statements:
                    self._sqlite.execute(sql, list(args))
                self._sqlite.commit()
            except Exception:
                self._sqlite.rollback()
                raise

    # -- multi-row upserts ------------------------------------------------
    def _upsert_rows(self, table: str, columns: Sequence[str],
                     rows: Sequence[Sequence[Any]], conflict: str) -> int:
        """INSERT many rows per statement, deduped by primary key (id).

        Dedupe matters: SQLite/libSQL rejects a multi-row
        ON CONFLICT DO UPDATE that would touch the same row twice.
        Last occurrence wins, matching sequential upsert order.
        """
        if not rows:
            return 0
        by_id: dict[Any, Sequence[Any]] = {}
        for row in rows:
            by_id[row[0]] = row
        unique = list(by_id.values())
        cols = ",".join(columns)
        one = "(" + ",".join("?" * len(columns)) + ")"
        statements = []
        for i in range(0, len(unique), self.write_batch_rows):
            chunk = unique[i:i + self.write_batch_rows]
            sql = (f"INSERT INTO {table} ({cols}) VALUES "
                   + ",".join(one for _ in chunk)
                   + f" ON CONFLICT(id) DO UPDATE SET {conflict}")
            args: list[Any] = []
            for row in chunk:
                args.extend(row)
            statements.append((sql, args))
        self.batch(statements)
        return len(unique)

    def init_schema(self) -> None:
        self.batch([(sql, []) for sql in SCHEMA])
        self._migrate()

    def _migrate(self) -> None:
        """Additive migrations for databases created before a column
        existed (live Turso DB included). Idempotent: checks first,
        and a duplicate-column race is ignored."""
        try:
            cols = {row.get("name") for row in
                    self.query("PRAGMA table_info(posts)")}
        except Exception:
            cols = set()
        if "body_bbcode" not in cols:
            try:
                self.execute(
                    "ALTER TABLE posts ADD COLUMN body_bbcode TEXT DEFAULT ''")
            except Exception as exc:
                if "duplicate" not in str(exc).lower():
                    raise

    # -- upserts (dedupe by primary key, multi-row statements) ----------
    def upsert_categories(self, categories: Iterable[dict]) -> int:
        now = utcnow()
        rows = [
            [c["id"], c.get("name", ""), c.get("description", ""),
             c.get("group_name", ""), c.get("topic_count", 0),
             c.get("post_count", 0), c.get("last_post_at", ""),
             c.get("last_post_by", ""), now]
            for c in categories
        ]
        return self._upsert_rows(
            "categories",
            ["id", "name", "description", "group_name", "topic_count",
             "post_count", "last_post_at", "last_post_by", "updated_at"],
            rows,
            """name=excluded.name, description=excluded.description,
               group_name=excluded.group_name,
               topic_count=excluded.topic_count,
               post_count=excluded.post_count,
               last_post_at=excluded.last_post_at,
               last_post_by=excluded.last_post_by,
               updated_at=excluded.updated_at""")

    def upsert_topics(self, topics: Iterable[dict]) -> int:
        now = utcnow()
        rows = [
            [t["id"], t.get("category_id", 0), t.get("title", ""),
             t.get("author", ""), t.get("replies", 0), t.get("views", 0),
             int(bool(t.get("sticky"))), int(bool(t.get("closed"))),
             t.get("last_post_at", ""), t.get("last_post_by", ""), now]
            for t in topics
        ]
        return self._upsert_rows(
            "topics",
            ["id", "category_id", "title", "author", "replies", "views",
             "sticky", "closed", "last_post_at", "last_post_by",
             "scraped_at"],
            rows,
            """category_id=CASE WHEN excluded.category_id>0
                 THEN excluded.category_id ELSE topics.category_id END,
               title=CASE WHEN excluded.title<>''
                 THEN excluded.title ELSE topics.title END,
               author=CASE WHEN excluded.author<>''
                 THEN excluded.author ELSE topics.author END,
               replies=excluded.replies, views=excluded.views,
               sticky=excluded.sticky, closed=excluded.closed,
               last_post_at=excluded.last_post_at,
               last_post_by=excluded.last_post_by,
               scraped_at=excluded.scraped_at""")

    def upsert_posts(self, posts: Iterable[dict]) -> int:
        now = utcnow()
        rows = [
            [p["id"], p.get("topic_id", 0), p.get("category_id", 0),
             p.get("author", ""), p.get("body_text", ""),
             p.get("body_bbcode", ""),
             p.get("created_at", ""), p.get("edited_at", ""),
             p.get("position", 0), now]
            for p in posts
        ]
        return self._upsert_rows(
            "posts",
            ["id", "topic_id", "category_id", "author", "body_text",
             "body_bbcode", "created_at", "edited_at", "position",
             "scraped_at"],
            rows,
            """topic_id=excluded.topic_id,
               category_id=CASE WHEN excluded.category_id>0
                 THEN excluded.category_id ELSE posts.category_id END,
               author=CASE WHEN excluded.author<>''
                 THEN excluded.author ELSE posts.author END,
               body_text=CASE WHEN excluded.body_text<>''
                 THEN excluded.body_text ELSE posts.body_text END,
               body_bbcode=CASE WHEN excluded.body_bbcode<>''
                 THEN excluded.body_bbcode ELSE posts.body_bbcode END,
               created_at=CASE WHEN excluded.created_at<>''
                 THEN excluded.created_at ELSE posts.created_at END,
               edited_at=excluded.edited_at, position=excluded.position,
               scraped_at=excluded.scraped_at""")

    # -- scrape state (resumable cursors) -------------------------------
    def get_state(self, key: str, default: str = "") -> str:
        rows = self.query("SELECT value FROM scrape_state WHERE key=?", [key])
        return rows[0]["value"] if rows else default

    def set_state(self, key: str, value: str) -> None:
        self.execute(
            """INSERT INTO scrape_state(key,value,updated_at) VALUES(?,?,?)
               ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at""",
            [key, value, utcnow()],
        )

    def get_states(self, keys: Sequence[str]) -> dict[str, str]:
        """Bulk cursor read: one query instead of one per topic/category."""
        out: dict[str, str] = {}
        keys = list(dict.fromkeys(keys))
        for i in range(0, len(keys), 200):
            chunk = keys[i:i + 200]
            marks = ",".join("?" * len(chunk))
            for row in self.query(
                    f"SELECT key, value FROM scrape_state WHERE key IN ({marks})",
                    chunk):
                out[row["key"]] = row["value"]
        return out

    def set_states(self, states: dict[str, str]) -> None:
        """Bulk cursor write in one batch (concurrent Turso pipelines)."""
        if not states:
            return
        now = utcnow()
        self.batch([
            ("""INSERT INTO scrape_state(key,value,updated_at) VALUES(?,?,?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value,
                updated_at=excluded.updated_at""", [key, value, now])
            for key, value in states.items()
        ])

    def topics_with_posts(self, topic_ids: Sequence[int]) -> set[int]:
        """Which of these topics already have indexed posts (one query)."""
        out: set[int] = set()
        ids = list(dict.fromkeys(int(t) for t in topic_ids))
        for i in range(0, len(ids), 200):
            chunk = ids[i:i + 200]
            marks = ",".join("?" * len(chunk))
            for row in self.query(
                    f"SELECT DISTINCT topic_id FROM posts "
                    f"WHERE topic_id IN ({marks})", chunk):
                out.add(int(row["topic_id"]))
        return out

    def record_run(self, mode: str, started: str, pages: int, topics: int,
                   posts: int, errors: int, note: str = "") -> None:
        self.execute(
            """INSERT INTO scrape_runs(started_at,finished_at,mode,pages,topics,posts,errors,note)
               VALUES(?,?,?,?,?,?,?,?)""",
            [started, utcnow(), mode, pages, topics, posts, errors, note[:500]],
        )

    # -- reads for the website ------------------------------------------
    _POST_COLS = """p.id, p.topic_id, p.category_id, p.author, p.body_text,
                    p.body_bbcode,
                    p.created_at, p.position, t.title AS topic_title,
                    c.name AS category_name"""

    def latest_posts(self, limit: int = 50, offset: int = 0) -> list[dict]:
        return self.query(
            f"""SELECT {self._POST_COLS} FROM posts p
                LEFT JOIN topics t ON t.id=p.topic_id
                LEFT JOIN categories c ON c.id=p.category_id
                ORDER BY p.created_at DESC, p.id DESC LIMIT ? OFFSET ?""",
            [limit, offset],
        )

    def search_posts(self, q: str = "", author: str = "", category_id: int = 0,
                     limit: int = 50, offset: int = 0) -> list[dict]:
        where, args = [], []
        if q:
            like = "%" + q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
            where.append("(p.body_text LIKE ? ESCAPE '\\' OR p.body_bbcode LIKE ? ESCAPE '\\' OR t.title LIKE ? ESCAPE '\\')")
            args += [like, like, like]
        if author:
            where.append("p.author = ?")
            args.append(author)
        if category_id:
            where.append("p.category_id = ?")
            args.append(category_id)
        clause = ("WHERE " + " AND ".join(where)) if where else ""
        return self.query(
            f"""SELECT {self._POST_COLS} FROM posts p
                LEFT JOIN topics t ON t.id=p.topic_id
                LEFT JOIN categories c ON c.id=p.category_id
                {clause}
                ORDER BY p.created_at DESC, p.id DESC LIMIT ? OFFSET ?""",
            args + [limit, offset],
        )

    def search_topics(self, q: str = "", limit: int = 50, offset: int = 0) -> list[dict]:
        if not q:
            return self.query(
                """SELECT t.*, c.name AS category_name FROM topics t
                   LEFT JOIN categories c ON c.id=t.category_id
                   ORDER BY t.last_post_at DESC, t.id DESC LIMIT ? OFFSET ?""", [limit, offset])
        like = "%" + q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
        return self.query(
            """SELECT t.*, c.name AS category_name FROM topics t
               LEFT JOIN categories c ON c.id=t.category_id
               WHERE t.title LIKE ? ESCAPE '\\' OR t.author LIKE ? ESCAPE '\\'
               ORDER BY t.last_post_at DESC, t.id DESC LIMIT ? OFFSET ?""",
            [like, like, limit, offset],
        )

    def trending_topics(self, limit: int = 15) -> list[dict]:
        """Most replied-to / viewed indexed topics (cache/DB only)."""
        return self.query(
            """SELECT t.*, c.name AS category_name FROM topics t
               LEFT JOIN categories c ON c.id=t.category_id
               ORDER BY (t.replies * 10 + t.views) DESC,
                        t.last_post_at DESC, t.id DESC LIMIT ?""", [limit])

    def categories(self) -> list[dict]:
        return self.query(
            "SELECT * FROM categories ORDER BY group_name, name")

    def category(self, category_id: int) -> dict | None:
        rows = self.query("SELECT * FROM categories WHERE id=?", [category_id])
        return rows[0] if rows else None

    def topics_in_category(self, category_id: int, limit: int = 50, offset: int = 0) -> list[dict]:
        return self.query(
            """SELECT * FROM topics WHERE category_id=?
               ORDER BY sticky DESC, last_post_at DESC, id DESC LIMIT ? OFFSET ?""",
            [category_id, limit, offset],
        )

    def topic(self, topic_id: int) -> dict | None:
        rows = self.query(
            """SELECT t.*, c.name AS category_name FROM topics t
               LEFT JOIN categories c ON c.id=t.category_id WHERE t.id=?""",
            [topic_id])
        return rows[0] if rows else None

    def posts_in_topic(self, topic_id: int, limit: int = 200, offset: int = 0) -> list[dict]:
        return self.query(
            f"""SELECT {self._POST_COLS} FROM posts p
                LEFT JOIN topics t ON t.id=p.topic_id
                LEFT JOIN categories c ON c.id=p.category_id
                WHERE p.topic_id=?
                ORDER BY p.position ASC, p.id ASC LIMIT ? OFFSET ?""",
            [topic_id, limit, offset],
        )

    def post(self, post_id: int) -> dict | None:
        rows = self.query(
            f"""SELECT {self._POST_COLS} FROM posts p
                LEFT JOIN topics t ON t.id=p.topic_id
                LEFT JOIN categories c ON c.id=p.category_id
                WHERE p.id=?""", [post_id])
        return rows[0] if rows else None

    def count_posts_in_topic(self, topic_id: int) -> int:
        rows = self.query("SELECT COUNT(*) AS n FROM posts WHERE topic_id=?", [topic_id])
        return int(rows[0]["n"]) if rows else 0

    def count_topics_in_category(self, category_id: int) -> int:
        rows = self.query("SELECT COUNT(*) AS n FROM topics WHERE category_id=?", [category_id])
        return int(rows[0]["n"]) if rows else 0

    def stats(self) -> dict:
        # ONE query / ONE Turso round-trip. This used to be 7 sequential
        # queries and took ~4s live; admin stats polled it every 5s.
        rows, last_run = self.query_many([
            ("""SELECT
                (SELECT COUNT(*) FROM categories) AS categories,
                (SELECT COUNT(*) FROM topics) AS topics,
                (SELECT COUNT(*) FROM posts) AS posts,
                (SELECT COUNT(*) FROM posts
                 WHERE body_bbcode<>'') AS posts_with_bbcode,
                (SELECT COUNT(DISTINCT author) FROM posts
                 WHERE author<>'') AS authors,
                (SELECT MAX(created_at) FROM posts) AS newest_post_at,
                (SELECT MIN(created_at) FROM posts
                 WHERE created_at<>'') AS oldest_post_at""", []),
            ("SELECT * FROM scrape_runs ORDER BY id DESC LIMIT 1", []),
        ])
        row = rows[0] if rows else {}
        return {
            "backend": self.backend,
            "categories": int(row.get("categories") or 0),
            "topics": int(row.get("topics") or 0),
            "posts": int(row.get("posts") or 0),
            "posts_with_bbcode": int(row.get("posts_with_bbcode") or 0),
            "authors": int(row.get("authors") or 0),
            "newest_post_at": row.get("newest_post_at") or "",
            "oldest_post_at": row.get("oldest_post_at") or "",
            "last_run": last_run[0] if last_run else None,
        }
