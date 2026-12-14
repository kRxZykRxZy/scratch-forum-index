"""Scratch forum scraper: SQLite, one database per category.

Layout:
    <db-root>/<category-id>.db    e.g. C:/db/7.db  (39 files total)
    <db-root>/counter.txt          live total posts indexed

Each category DB has posts (id, topic_id, author, body_text,
body_bbcode, body_html, dates, position, url, topic title/author),
topics and meta tables, indexes on topic/author/date, and an FTS5
full-text index over body_text+body_bbcode (when SQLite supports it).
WAL mode. Resume is by post ids already in the DB (plus any legacy
<category>/<topic>/<post>.jsonl files, which are auto-migrated into
SQLite on start/count and then marked migrated, never deleted).

Posts accumulate in a RAM cache (5GB default) and flush into SQLite
in one transaction per category ONLY at 5GB, on the UI Flush button,
or safety flush on stop/finish. counter.txt increments live on cache
entry. Crash before flush loses cached posts; they re-scrape next run.
Proxies rotate with per-proxy health/backoff; direct is fallback.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import gzip
import http.client
import io
import socket
import sqlite3
import ssl
import html as html_lib
import json
import os
import queue
import re
import sys
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
from pathlib import Path

BASE = "https://scratch.mit.edu"
USER_AGENT = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
              "AppleWebKit/537.36 (KHTML, like Gecko) "
              "Chrome/131.0 Safari/537.36 scratch-forum-scraper/2.0")
VOID = {"br", "img", "hr", "meta", "link", "input", "area", "base",
        "col", "embed", "source", "track", "wbr"}


COLAB_DRIVE_ROOT = "/content/drive/MyDrive/scratch-forum-db"


def in_colab() -> bool:
    return bool(os.environ.get("COLAB_RELEASE_TAG")
                or os.path.isdir("/content/drive"))


def default_db_root() -> str:
    env = os.environ.get("DB_ROOT") or os.environ.get("SCRAPER_DB_ROOT")
    if env:
        return env
    if in_colab():
        return COLAB_DRIVE_ROOT
    return "C:/db" if os.name == "nt" else "db"


# ---------------------------------------------------------------- HTML DOM
class Node:
    __slots__ = ("tag", "attrs", "children", "parent")

    def __init__(self, tag, attrs, parent=None):
        self.tag, self.attrs, self.parent = tag, attrs, parent
        self.children = []

    @property
    def classes(self):
        return (self.attrs.get("class") or "").split()

    def iter(self):
        yield self
        for c in self.children:
            if isinstance(c, Node):
                yield from c.iter()

    def find_all(self, tag=None, cls=None):
        return [n for n in self.iter()
                if (tag is None or n.tag == tag)
                and (cls is None or cls in n.classes)]

    def text(self):
        parts = []

        def walk(n):
            if n.tag in ("script", "style"):
                return
            if any(c in ("postsignature", "signature") for c in n.classes):
                return
            for c in n.children:
                if isinstance(c, str):
                    parts.append(c)
                else:
                    if c.tag in ("br", "p", "div", "li", "blockquote", "pre", "tr"):
                        parts.append("\n")
                    walk(c)
                    if c.tag in ("p", "div", "li", "blockquote", "pre"):
                        parts.append("\n")

        walk(self)
        t = re.sub(r"[ \t\r\f\v]+", " ", "".join(parts))
        return re.sub(r"\n\s*\n+", "\n\n", t).strip()

    def inner_html(self):
        out = []
        for c in self.children:
            if isinstance(c, str):
                out.append(html_lib.escape(c))
            else:
                attrs = "".join(
                    f' {k}="{html_lib.escape(str(v), quote=True)}"'
                    for k, v in c.attrs.items() if v is not None)
                if c.tag in VOID:
                    out.append(f"<{c.tag}{attrs}>")
                else:
                    out.append(f"<{c.tag}{attrs}>{c.inner_html()}</{c.tag}>")
        return "".join(out)


class _DOM(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.root = Node("root", {})
        self.stack = [self.root]

    def handle_starttag(self, tag, attrs):
        n = Node(tag, dict(attrs), self.stack[-1])
        self.stack[-1].children.append(n)
        if tag not in VOID:
            self.stack.append(n)

    def handle_startendtag(self, tag, attrs):
        self.stack[-1].children.append(Node(tag, dict(attrs), self.stack[-1]))

    def handle_endtag(self, tag):
        for i in range(len(self.stack) - 1, 0, -1):
            if self.stack[i].tag == tag:
                del self.stack[i:]
                return

    def handle_data(self, data):
        if data.strip() or data == " ":
            self.stack[-1].children.append(data)


def parse_dom(html):
    p = _DOM()
    try:
        p.feed(html)
    except Exception:
        pass
    return p.root


_MONTHS = {m: i + 1 for i, m in enumerate(
    ["jan", "feb", "mar", "apr", "may", "jun",
     "jul", "aug", "sep", "oct", "nov", "dec"])}


def normalize_date(text, now=None):
    if not text:
        return ""
    now = now or datetime.now(timezone.utc)
    text = " ".join(str(text).split())
    m = re.search(r"(Today|Yesterday)\s+(\d{1,2}):(\d{2}):(\d{2})", text, re.I)
    if m:
        day = now.date() - (timedelta(days=1)
                            if m.group(1).lower() == "yesterday"
                            else timedelta(0))
        return f"{day.isoformat()} {int(m.group(2)):02d}:{m.group(3)}:{m.group(4)}"
    m = re.search(r"([A-Za-z]{3,9})\.?\s+(\d{1,2}),\s+(\d{4})\s+"
                  r"(\d{1,2}):(\d{2}):(\d{2})", text)
    if m and m.group(1)[:3].lower() in _MONTHS:
        return (f"{m.group(3)}-{_MONTHS[m.group(1)[:3].lower()]:02d}-"
                f"{int(m.group(2)):02d} {int(m.group(4)):02d}:"
                f"{m.group(5)}:{m.group(6)}")
    m = re.search(r"(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2}):(\d{2})", text)
    return (f"{m.group(1)}-{m.group(2)}-{m.group(3)} "
            f"{m.group(4)}:{m.group(5)}:{m.group(6)}") if m else ""


def _int(text):
    d = re.sub(r"[^0-9]", "", text or "")
    return int(d) if d else 0


def max_page(html):
    pages = [int(n) for n in re.findall(r"[?&]page=(\d+)", html or "")]
    return max(pages) if pages else 1


def parse_categories(html):
    root, out = parse_dom(html), {}
    for row in root.find_all("tr"):
        for a in row.find_all("a"):
            m = re.fullmatch(r"/discuss/(\d+)/?", a.attrs.get("href") or "")
            if m and a.text().strip():
                cells = [c.text() for c in row.children
                         if isinstance(c, Node) and c.tag in ("td", "th")]
                nums = [_int(c) for c in cells[1:3]]
                cid = int(m.group(1))
                out[cid] = {"id": cid, "name": a.text().strip(),
                            "topic_count": nums[0] if nums else 0,
                            "post_count": nums[1] if len(nums) > 1 else 0}
                break
    return [out[k] for k in sorted(out)]


def parse_topic_list(html, category_id):
    root, out = parse_dom(html), {}
    for row in root.find_all("tr"):
        link = tid = None
        for a in row.find_all("a"):
            m = re.match(r"/discuss/topic/(\d+)/?", a.attrs.get("href") or "")
            if m and a.text().strip():
                link, tid = a, int(m.group(1))
                break
        if not link:
            continue
        cells = [c.text() for c in row.children
                 if isinstance(c, Node) and c.tag in ("td", "th")]
        author = ""
        m = re.search(r"\bby\s+([A-Za-z0-9_\-]+)", cells[0] if cells else "")
        if m:
            author = m.group(1)
        if not author:
            for a in row.find_all("a"):
                m = re.match(r"/users/([^/]+)/?", a.attrs.get("href") or "")
                if m:
                    author = m.group(1)
                    break
        nums = [_int(c) for c in cells[1:3]]
        out[tid] = {"id": tid, "category_id": int(category_id),
                    "title": link.text().strip(), "author": author,
                    "replies": nums[0] if nums else 0,
                    "views": nums[1] if len(nums) > 1 else 0,
                    "sticky": "sticky" in row.classes,
                    "closed": "closed" in row.classes}
    return list(out.values())


def parse_topic_title(html):
    root = parse_dom(html)
    for n in root.find_all("h1"):
        if n.text().strip():
            return n.text().strip()
    for n in root.find_all("title"):
        t = re.sub(r"\s*[-|]\s*Discuss Scratch\s*$", "", n.text().strip())
        if t:
            return t
    return ""


# ------------------------------------------------------------------ BBCode
def _abs_url(url):
    url = (url or "").strip()
    if url.startswith("//"):
        return "https:" + url
    if url.startswith("/"):
        return BASE + url
    return url


def _style(style, prop):
    m = re.search(rf"(?:^|;)\s*{re.escape(prop)}\s*:\s*([^;]+)",
                  style or "", re.I)
    return m.group(1).strip() if m else ""


def _wrap(tag, inner, attr=""):
    if not inner.strip():
        return inner
    return f"[{tag}={attr}]{inner}[/{tag}]" if attr else f"[{tag}]{inner}[/{tag}]"


def _raw(node):
    parts = []
    for c in node.children:
        if isinstance(c, str):
            parts.append(c)
        elif c.tag == "br":
            parts.append("\n")
        else:
            parts.append(_raw(c))
    return "".join(parts).strip("\n")


def html_to_bbcode(node):
    """Rendered post HTML -> BBCode, preserved per post as body_bbcode."""
    def conv(n, skip=None):
        if n is skip or n.tag in ("script", "style"):
            return ""
        if any(c in ("postsignature", "signature") for c in n.classes):
            return ""
        tag, style = n.tag, n.attrs.get("style") or ""
        if tag == "br":
            return "\n"
        if tag == "hr":
            return "\n[hr]\n"
        if tag == "img":
            src, alt = _abs_url(n.attrs.get("src")), (n.attrs.get("alt") or "").strip()
            if alt and ("smilie" in src or "emoticon" in src):
                return alt.replace("[", "\\[")
            return f"[img]{src}[/img]" if src else alt
        classes = " ".join(n.classes).lower()
        if "scratchblocks" in classes or "bb-scratchblocks" in classes:
            return f"\n[scratchblocks]\n{_raw(n)}\n[/scratchblocks]\n"
        if tag == "pre" or "codebox" in n.classes:
            return f"\n[code]\n{_raw(n)}\n[/code]\n"
        if tag == "code":
            return _wrap("code", _raw(n))
        inner = "".join(c.replace("[", "\\[") if isinstance(c, str)
                        else conv(c, skip) for c in n.children)
        if tag in ("strong", "b"):
            return _wrap("b", inner)
        if tag in ("em", "i"):
            return _wrap("i", inner)
        if tag == "u":
            return _wrap("u", inner)
        if tag in ("s", "strike", "del"):
            return _wrap("s", inner)
        if tag in ("sub", "sup"):
            return _wrap(tag, inner)
        if tag == "a":
            href = _abs_url(n.attrs.get("href"))
            if not href:
                return inner
            return (f"[url]{href}[/url]" if inner.strip() in (href, href.rstrip("/"))
                    else _wrap("url", inner, href))
        if tag == "blockquote":
            author, cite = "", None
            for c in n.find_all("cite"):
                m = re.match(r"\s*(.+?)\s+wrote:\s*$", c.text().strip())
                if m:
                    author, cite = m.group(1).strip(), c
                    break
            if cite is not None:
                inner = "".join(c.replace("[", "\\[") if isinstance(c, str)
                                else conv(c, cite) for c in n.children)
            return "\n" + _wrap("quote", inner.strip(), author) + "\n"
        if tag in ("ul", "ol"):
            kind = ""
            if tag == "ol":
                kind = (n.attrs.get("type") or "1").strip()
                if kind not in ("1", "a", "A", "i", "I"):
                    kind = "1"
            items = []
            for c in n.children:
                if isinstance(c, Node) and c.tag == "li":
                    item = "".join(x.replace("[", "\\[") if isinstance(x, str)
                                   else conv(x, skip) for x in c.children).strip()
                    items.append(f"[*]{item}[/*]")
            return f"\n[list={kind}]\n" + "\n".join(items) + "\n[/list]\n" \
                if kind else "\n[list]\n" + "\n".join(items) + "\n[/list]\n"
        if "spoiler" in n.classes:
            return "\n" + _wrap("spoiler", inner.strip()) + "\n"
        if tag in ("h1", "h2", "h3", "h4", "h5", "h6"):
            return "\n\n" + _wrap("b", inner.strip()) + "\n\n"
        if tag == "p":
            return f"\n\n{inner.strip()}\n\n" if inner.strip() else ""
        align = (_style(style, "text-align") or n.attrs.get("align") or "").lower()
        if align in ("center", "left", "right", "justify") and inner.strip():
            inner = "\n" + _wrap(align, inner.strip()) + "\n"
        color = _style(style, "color") or n.attrs.get("color") or ""
        if color and inner.strip():
            inner = _wrap("color", inner, color.strip())
        size = _style(style, "font-size") or n.attrs.get("size") or ""
        numeric = re.sub(r"[^0-9.]", "", size)
        if numeric and inner.strip():
            inner = _wrap("size", inner, numeric.rstrip("."))
        if _style(style, "font-weight") in ("bold", "700", "800", "900"):
            inner = _wrap("b", inner)
        if _style(style, "font-style") == "italic":
            inner = _wrap("i", inner)
        if "underline" in _style(style, "text-decoration"):
            inner = _wrap("u", inner)
        if "line-through" in _style(style, "text-decoration"):
            inner = _wrap("s", inner)
        if tag in ("div", "section", "article", "table", "figure", "li"):
            return f"\n{inner}\n" if inner.strip() else inner
        return inner

    out = conv(node)
    out = re.sub(r"[ \t]+\n", "\n", out)
    return re.sub(r"\n{3,}", "\n\n", out).strip()



def parse_posts(html, topic_id, category_id=0, page=1, per_page=20):
    root = parse_dom(html)
    containers = [n for n in root.iter()
                  if re.fullmatch(r"p\d+", n.attrs.get("id") or "")]
    if not containers:
        containers = [n for n in root.iter() if "post" in n.classes]
    ids = {id(c) for c in containers}

    def nested(n):
        p = n.parent
        while p is not None:
            if id(p) in ids:
                return True
            p = p.parent
        return False

    posts = {}
    for box in [c for c in containers if not nested(c)]:
        m = re.fullmatch(r"p(\d+)", box.attrs.get("id") or "")
        pid, date_text = (int(m.group(1)) if m else 0), ""
        for a in box.find_all("a"):
            m = re.match(r"/discuss/post/(\d+)/?", a.attrs.get("href") or "")
            if m:
                pid = pid or int(m.group(1))
                if a.text().strip():
                    date_text = a.text().strip()
                break
        if not pid:
            continue
        author = ""
        for n in box.iter():
            if "username" in n.classes and n.text().strip():
                author = n.text().strip().split()[0]
                break
        if not author:
            for a in box.find_all("a"):
                m = re.match(r"/users/([^/]+)/?", a.attrs.get("href") or "")
                if m:
                    author = m.group(1)
                    break
        body_node = None
        for cls in ("postmsg", "entry-content", "post_body",
                    "postbody-content", "message", "postright"):
            found = box.find_all(cls=cls)
            if found:
                body_node = found[0]
                break
        body_node = body_node or box
        body = re.sub(r"^#\d+\s*", "", body_node.text()).strip()
        body = re.sub(r"\n*Last edited by\s+\S+\s*\([^)]+\)\s*$",
                      "", body).strip()
        m = re.search(r"#(\d+)\b", box.text()[:200])
        edited = re.search(r"Last edited by\s+\S+\s*\(([^)]+)\)", box.text())
        bbcode = html_to_bbcode(body_node)
        bbcode = re.sub(r"^#\d+\s*", "", bbcode).strip()
        bbcode = re.sub(r"\n*Last edited by\s+\S+\s*\([^)]+\)\s*$",
                        "", bbcode).strip()
        posts[pid] = {
            "id": pid, "topic_id": int(topic_id),
            "category_id": int(category_id), "author": author,
            "body_text": body, "body_bbcode": bbcode,
            "body_html": body_node.inner_html(),
            "created_at": normalize_date(date_text),
            "edited_at": normalize_date(edited.group(1)) if edited else "",
            "position": int(m.group(1)) if m else 0,
            "url": f"{BASE}/discuss/post/{pid}/",
        }
    ordered = sorted(posts.values(),
                     key=lambda p: (p["position"] or 10 ** 9, p["id"]))
    for i, p in enumerate(ordered):
        if not p["position"]:
            p["position"] = (page - 1) * per_page + i + 1
    return ordered


# ------------------------------------------------------------------- store
POST_COLUMNS = ("id", "topic_id", "category_id", "author", "body_text",
                "body_bbcode", "body_html", "created_at", "edited_at",
                "position", "url", "topic_title", "topic_author",
                "scraped_at")
SCHEMA = """
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS topics(
  id INTEGER PRIMARY KEY, category_id INTEGER NOT NULL,
  title TEXT DEFAULT '', author TEXT DEFAULT '',
  replies INTEGER DEFAULT 0, views INTEGER DEFAULT 0,
  updated_at TEXT DEFAULT '');
CREATE TABLE IF NOT EXISTS posts(
  id INTEGER PRIMARY KEY, topic_id INTEGER NOT NULL,
  category_id INTEGER NOT NULL, author TEXT DEFAULT '',
  body_text TEXT DEFAULT '', body_bbcode TEXT DEFAULT '',
  body_html TEXT DEFAULT '', created_at TEXT DEFAULT '',
  edited_at TEXT DEFAULT '', position INTEGER DEFAULT 0,
  url TEXT DEFAULT '', topic_title TEXT DEFAULT '',
  topic_author TEXT DEFAULT '', scraped_at TEXT DEFAULT '');
CREATE INDEX IF NOT EXISTS idx_posts_topic ON posts(topic_id, position);
CREATE INDEX IF NOT EXISTS idx_posts_author ON posts(author);
CREATE INDEX IF NOT EXISTS idx_posts_created ON posts(created_at);
CREATE INDEX IF NOT EXISTS idx_topics_author ON topics(author);
"""
FTS_SCHEMA = """
CREATE VIRTUAL TABLE IF NOT EXISTS posts_fts USING fts5(
  body_text, body_bbcode, content='posts', content_rowid='id');
CREATE TRIGGER IF NOT EXISTS posts_fts_ai AFTER INSERT ON posts BEGIN
  INSERT INTO posts_fts(rowid, body_text, body_bbcode)
  VALUES (new.id, new.body_text, new.body_bbcode); END;
"""


class SqliteStore:
    """One SQLite DB per category: <root>/<category-id>.db

    Plus <root>/counter.txt: live total, resumed on start, seeded once
    from the DBs (after legacy JSONL migration) if missing.
    Legacy <root>/<category>/<topic>/<post>.jsonl files are migrated
    in (INSERT OR IGNORE, batched) and the category folder marked
    .migrated-to-sqlite; originals are left untouched.
    """

    COUNTER_FLUSH_SECONDS = 0.1

    def __init__(self, root, fsync=False, fts=True, drive_safe=None):
        self.root = Path(root)
        self.fsync = fsync
        self.fts = fts
        # Google Drive (Colab mount) is FUSE: WAL needs shared-memory
        # mmap and mmap_size can SIGBUS there. Use a rollback journal,
        # no mmap, full sync when the DBs live on Drive.
        self.drive_safe = (str(self.root).startswith("/content/drive")
                           if drive_safe is None else drive_safe)
        self._conns = {}
        self._locks = {}
        self._guard = threading.Lock()
        self._counter = None
        self._counter_lock = threading.Lock()
        self._counter_dirty = False
        self._counter_flushed_at = 0.0
        self.counter_source = ""
        self.legacy_migrated = 0

    # -- connections ------------------------------------------------------
    def db_path(self, category_id):
        return self.root / f"{int(category_id)}.db"

    def _conn(self, category_id):
        cid = int(category_id)
        with self._guard:
            if cid not in self._conns:
                self.root.mkdir(parents=True, exist_ok=True)
                conn = sqlite3.connect(str(self.db_path(cid)),
                                       check_same_thread=False,
                                       timeout=60)
                if self.drive_safe:
                    conn.execute("PRAGMA journal_mode=TRUNCATE")
                    conn.execute("PRAGMA synchronous=FULL")
                    conn.execute("PRAGMA mmap_size=0")
                else:
                    conn.execute("PRAGMA journal_mode=WAL")
                    conn.execute("PRAGMA synchronous=%s" %
                                 ("FULL" if self.fsync else "NORMAL"))
                    conn.execute("PRAGMA mmap_size=268435456")
                conn.execute("PRAGMA temp_store=MEMORY")
                conn.execute("PRAGMA cache_size=-65536")
                conn.executescript(SCHEMA)
                if self.fts:
                    try:
                        conn.executescript(FTS_SCHEMA)
                    except sqlite3.Error:
                        pass        # SQLite built without FTS5
                conn.execute(
                    "INSERT OR IGNORE INTO meta VALUES('category_id',?)",
                    (str(cid),))
                conn.execute(
                    "INSERT OR IGNORE INTO meta VALUES('schema_version','1')")
                conn.commit()
                self._conns[cid] = conn
                self._locks[cid] = threading.Lock()
            return self._conns[cid], self._locks[cid]

    def close(self):
        with self._guard:
            for conn in self._conns.values():
                try:
                    conn.commit(); conn.close()
                except sqlite3.Error:
                    pass
            self._conns.clear()

    def category_ids(self):
        try:
            return sorted(int(p.stem) for p in self.root.glob("*.db")
                          if p.stem.isdigit())
        except OSError:
            return []

    # -- counter.txt ------------------------------------------------------
    @property
    def counter_path(self):
        return self.root / "counter.txt"

    def read_counter_file(self):
        try:
            return max(0, int(self.counter_path.read_text(
                encoding="utf-8").strip().split()[0]))
        except (OSError, ValueError, IndexError):
            return None

    def load_counter(self):
        with self._counter_lock:
            if self._counter is None:
                value = self.read_counter_file()
                if value is not None:
                    self._counter = value
                    self.counter_source = "file"
            return self._counter

    def ensure_counter(self):
        with self._counter_lock:
            if self._counter is not None:
                return self._counter
            value = self.read_counter_file()
            if value is not None:
                self._counter, self.counter_source = value, "file"
            else:
                self.migrate_legacy()
                counted = self.count_all()["posts"]
                self._counter = counted
                self.counter_source = "counted" if counted else "new"
                self._counter_dirty = True
                self._flush_counter_locked(force=True)
            return self._counter

    def counter_value(self):
        with self._counter_lock:
            return self._counter

    def _flush_counter_locked(self, force=False):
        if self._counter is None or not self._counter_dirty:
            return False
        now = time.monotonic()
        if not force and now - self._counter_flushed_at < \
                self.COUNTER_FLUSH_SECONDS:
            return False
        self.root.mkdir(parents=True, exist_ok=True)
        tmp = self.root / f".counter.txt.{os.getpid()}." \
                          f"{threading.get_ident()}.tmp"
        try:
            with open(tmp, "w", encoding="utf-8", newline=chr(10)) as f:
                f.write(str(self._counter)+chr(10))
                if self.fsync:
                    f.flush(); os.fsync(f.fileno())
            os.replace(tmp, self.counter_path)
        finally:
            try:
                tmp.unlink()
            except OSError:
                pass
        self._counter_dirty = False
        self._counter_flushed_at = now
        return True

    def flush_counter(self, force=True):
        with self._counter_lock:
            return self._flush_counter_locked(force=force)

    def maybe_flush_counter(self):
        with self._counter_lock:
            return self._flush_counter_locked(force=False)

    def increment_counter(self, n=1):
        self.ensure_counter()
        with self._counter_lock:
            self._counter += n
            self._counter_dirty = True
            self._flush_counter_locked()
            return self._counter

    def adjust_counter(self, delta):
        self.ensure_counter()
        with self._counter_lock:
            self._counter = max(0, self._counter + int(delta))
            self._counter_dirty = True
            self._flush_counter_locked()
            return self._counter

    def set_counter(self, value):
        with self._counter_lock:
            self._counter = max(0, int(value))
            self.counter_source = "counted"
            self._counter_dirty = True
            self._flush_counter_locked(force=True)
            return self._counter

    # -- posts --------------------------------------------------------------
    def existing_ids(self, category_id, topic_id):
        ids = set()
        if self.db_path(category_id).exists():
            conn, lock = self._conn(category_id)
            with lock:
                ids = {r[0] for r in conn.execute(
                    "SELECT id FROM posts WHERE topic_id=?",
                    (int(topic_id),))}
        # Legacy JSONL not yet migrated still counts for resume.
        d = self.root / str(int(category_id)) / str(int(topic_id))
        try:
            ids |= {int(p.stem) for p in d.iterdir()
                    if p.suffix == ".jsonl" and p.stem.isdigit()}
        except (FileNotFoundError, NotADirectoryError):
            pass
        return ids

    def existing_count(self, category_id, topic_id):
        return len(self.existing_ids(category_id, topic_id))

    @staticmethod
    def _row(post, category_id):
        return tuple(
            int(post.get(c) or 0) if c in ("id", "topic_id", "position")
            else int(category_id) if c == "category_id"
            else str(post.get(c) or "") for c in POST_COLUMNS)

    def write_posts(self, category_id, posts):
        """Insert a batch in ONE transaction. Returns (written, existed).
        Existing ids are ignored, never overwritten. No counter change:
        the RAM cache counted them on entry."""
        posts = list(posts)
        if not posts:
            return 0, 0
        conn, lock = self._conn(category_id)
        sql = ("INSERT OR IGNORE INTO posts(%s) VALUES (%s)" %
               (",".join(POST_COLUMNS), ",".join("?" * len(POST_COLUMNS))))
        with lock:
            ids = [int(p["id"]) for p in posts]
            pre = set()
            for i in range(0, len(ids), 900):
                chunk = ids[i:i + 900]
                marks = ",".join("?" * len(chunk))
                pre |= {r[0] for r in conn.execute(
                    f"SELECT id FROM posts WHERE id IN ({marks})", chunk)}
            written = len(set(ids) - pre)
            with conn:      # transaction: all or nothing
                conn.executemany(sql, [self._row(p, category_id)
                                       for p in posts])
                topics = {}
                for p in posts:
                    topics[int(p["topic_id"])] = p
                conn.executemany(
                    "INSERT INTO topics(id,category_id,title,author,"
                    "updated_at) VALUES(?,?,?,?,?) ON CONFLICT(id) DO "
                    "UPDATE SET title=excluded.title,"
                    "author=excluded.author,updated_at=excluded.updated_at",
                    [(tid, int(category_id),
                      str(p.get("topic_title") or ""),
                      str(p.get("topic_author") or ""),
                      str(p.get("scraped_at") or ""))
                     for tid, p in topics.items()])
        return written, len(posts) - written

    def write_post(self, post):
        """Direct insert (tests/tools); scraper goes via RAM cache."""
        self.ensure_counter()
        written, _ = self.write_posts(post["category_id"], [post])
        if written:
            self.increment_counter()
            return True
        return False

    def get_post(self, category_id, post_id):
        conn, lock = self._conn(category_id)
        with lock:
            cur = conn.execute("SELECT %s FROM posts WHERE id=?" %
                               ",".join(POST_COLUMNS), (int(post_id),))
            row = cur.fetchone()
        return dict(zip(POST_COLUMNS, row)) if row else None

    def search(self, category_id, query, limit=50):
        """FTS5 search if available, else LIKE. Returns post dicts."""
        conn, lock = self._conn(category_id)
        with lock:
            try:
                cur = conn.execute(
                    "SELECT p.%s FROM posts_fts f JOIN posts p "
                    "ON p.id=f.rowid WHERE posts_fts MATCH ? LIMIT ?" %
                    ",p.".join(POST_COLUMNS), (query, int(limit)))
            except sqlite3.Error:
                cur = conn.execute(
                    "SELECT %s FROM posts WHERE body_text LIKE ? "
                    "LIMIT ?" % ",".join(POST_COLUMNS),
                    (f"%{query}%", int(limit)))
            return [dict(zip(POST_COLUMNS, r)) for r in cur.fetchall()]

    # -- legacy JSONL migration ---------------------------------------------
    def legacy_categories(self):
        try:
            return sorted(int(p.name) for p in self.root.iterdir()
                          if p.is_dir() and p.name.isdigit()
                          and not (p / ".migrated-to-sqlite").exists())
        except OSError:
            return []

    def migrate_legacy(self, log=None, batch=2000):
        """Import <cat>/<topic>/<post>.jsonl into <cat>.db, batched.
        Originals kept; folder marked migrated when done. Resumable:
        INSERT OR IGNORE, marker only written after a full pass."""
        total = 0
        for cid in self.legacy_categories():
            cat_dir = self.root / str(cid)
            pending = []
            for topic_dir in sorted(cat_dir.iterdir()):
                if not topic_dir.is_dir() or not topic_dir.name.isdigit():
                    continue
                for f in topic_dir.iterdir():
                    if f.suffix != ".jsonl" or not f.stem.isdigit():
                        continue
                    try:
                        post = json.loads(f.read_text(encoding="utf-8"))
                    except (OSError, ValueError):
                        continue
                    post.setdefault("id", int(f.stem))
                    post.setdefault("topic_id", int(topic_dir.name))
                    post["category_id"] = cid
                    pending.append(post)
                    if len(pending) >= batch:
                        total += self.write_posts(cid, pending)[0]
                        pending = []
            if pending:
                total += self.write_posts(cid, pending)[0]
            try:
                (cat_dir / ".migrated-to-sqlite").write_text(
                    datetime.now().isoformat() + chr(10), encoding="utf-8")
            except OSError:
                pass
            if log:
                log(f"migrated legacy category {cid} JSONL -> {cid}.db")
        self.legacy_migrated += total
        return total

    def checkpoint(self):
        """WAL checkpoint so .db files are complete on disk/Drive."""
        with self._guard:
            items = list(self._conns.items())
        for cid, conn in items:
            with self._locks[cid]:
                try:
                    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                except sqlite3.Error:
                    pass

    def count_all(self):
        """Posts/topics/categories across category DBs (fast COUNT)."""
        total = topics = 0
        cats = self.category_ids()
        for cid in cats:
            conn, lock = self._conn(cid)
            with lock:
                total += conn.execute(
                    "SELECT COUNT(*) FROM posts").fetchone()[0]
                topics += conn.execute(
                    "SELECT COUNT(*) FROM topics").fetchone()[0]
        return {"posts": total, "topics": topics,
                "categories": len(cats),
                "legacy_unmigrated": self.legacy_categories()}


# Backwards-compatible name (old FS store).
FileStore = SqliteStore


# ---------------------------------------------------------------- RAM cache
class RamCache:
    """5GB RAM cache of scraped posts; disk only on flush.

    Posts are serialised once, held as bytes keyed by
    (category, topic, post), and flushed into
    <root>/<category>.db when the cache reaches the
    flush threshold (default = the 5GB cap: never auto-flush
    below 5GB), on manual flush (UI button), or safety flush on
    stop/finish. Flushing swaps the buffer out and
    writes it in a background thread; producers keep filling the new
    buffer until cached + flushing bytes would exceed the cap, then
    they wait (backpressure) so total RAM stays bounded. With the
    default flush-at-cap that means scraping pauses while the 5GB
    empties to disk, then continues automatically.

    counter.txt increments when a post enters the cache (live total),
    not on flush. Failed flush writes are put back in the cache, never
    dropped. A crash before flush loses cached posts; they re-scrape
    next run because resume is by post ids in SQLite.
    """

    ENTRY_OVERHEAD = 160        # dict/key/topic-index RAM per post, approx

    def __init__(self, store, cap_bytes=5 * 1024 ** 3, flush_bytes=None,
                 log=None):
        self.store = store
        self.cap_bytes = max(1, int(cap_bytes))
        self.flush_bytes = max(1, int(flush_bytes or cap_bytes))
        self._log = log or (lambda msg: None)
        self._cond = threading.Condition()
        self._posts = {}                    # key -> post dict
        self._topic_ids = {}                # (cat, topic) -> {post ids}
        self._bytes = 0
        self._flushing = False
        self._flushing_bytes = 0
        self._flushing_count = 0
        self._flush_thread = None
        self.flush_count = 0
        self.posts_flushed = 0
        self.flush_errors = 0
        self.last_flush_at = ""
        self.last_flush_reason = ""
        self.last_flush_posts = 0
        self.last_flush_seconds = 0.0
        self._auto_flush_cooldown_until = 0.0   # after failed flush
        self._last_flush_failed = 0

    # -- limits -----------------------------------------------------------
    def set_limits(self, cap_bytes=None, flush_bytes=None):
        with self._cond:
            if cap_bytes:
                self.cap_bytes = max(1, int(cap_bytes))
            if flush_bytes:
                self.flush_bytes = max(1, int(flush_bytes))
            self._cond.notify_all()
        if self._bytes >= self.flush_bytes:
            self.flush_async("limit lowered")

    def _total_bytes_locked(self):
        return self._bytes + self._flushing_bytes

    # -- intake -------------------------------------------------------------
    def contains(self, category_id, topic_id, post_id):
        with self._cond:
            return (int(category_id), int(topic_id), int(post_id)) in self._posts

    def topic_ids(self, category_id, topic_id):
        with self._cond:
            return set(self._topic_ids.get(
                (int(category_id), int(topic_id)), ()))

    def add(self, post, stop=None):
        """Cache one post. True if newly cached (counter incremented),
        False if already cached / stopping while waiting for space."""
        key = (int(post["category_id"]), int(post["topic_id"]),
               int(post["id"]))
        size = len(json.dumps(post, ensure_ascii=False,
                              separators=(",", ":")).encode("utf-8")) \
            + self.ENTRY_OVERHEAD
        with self._cond:
            while True:
                if key in self._posts:
                    return False
                total = self._total_bytes_locked()
                # A single post bigger than the cap is accepted alone
                # (then flushed at once) rather than deadlocking.
                alone = not self._posts and not self._flushing
                if alone or total + size <= self.cap_bytes:
                    break
                if self._bytes >= self.flush_bytes or not self._flushing:
                    self._start_flush_locked("cache full")
                if stop is not None and stop.is_set():
                    return False     # not counted; re-scraped next run
                self._cond.wait(timeout=0.25)
            self._posts[key] = post
            self._topic_ids.setdefault(key[:2], set()).add(key[2])
            self._bytes += size
            over = self._bytes >= self.flush_bytes
        self.store.increment_counter()       # live counter.txt
        if over:
            self.flush_async("cache full")
        return True

    # -- flushing -------------------------------------------------------------
    def _start_flush_locked(self, reason, force=False):
        """Swap buffer out and write it in a thread. Caller holds _cond.
        Returns True if a flush was started. Auto flushes respect a
        cooldown after write failures (no hammering a full disk);
        manual/stop flushes force."""
        if self._flushing or not self._posts:
            return False
        if not force and time.monotonic() < self._auto_flush_cooldown_until:
            return False
        snapshot, self._posts = self._posts, {}
        self._topic_ids = {}
        self._flushing_bytes, self._bytes = self._bytes, 0
        self._flushing_count = len(snapshot)
        self._flushing = True
        self.last_flush_reason = reason
        self._flush_thread = threading.Thread(
            target=self._flush_worker, args=(snapshot, reason),
            daemon=True, name="cache-flush")
        self._flush_thread.start()
        self._log(f"cache flush started ({reason}): "
                  f"{len(snapshot):,} posts, "
                  f"{self._flushing_bytes / 1048576:.1f} MB -> "
                  f"{self.store.root}")
        return True

    def flush_async(self, reason="manual"):
        with self._cond:
            started = self._start_flush_locked(
                reason, force=(reason in ("manual", "colab-auto")))
        return started

    def flush_sync(self, reason="manual", timeout=None):
        """Flush everything cached (and wait out any flush in flight).

        Bounded rounds: if writes keep failing the failed posts stay
        in cache and this returns False instead of looping forever.
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        rounds = 0
        while True:
            with self._cond:
                if not self._flushing and not self._posts:
                    return True
                if not self._flushing:
                    if rounds and self._last_flush_failed and \
                            not self.last_flush_posts:
                        return False    # no progress: failures cached
                    if rounds >= 3:
                        return False    # failures remain cached
                    rounds += 1
                    self._start_flush_locked(reason, force=True)
                wait = 0.25
                if deadline is not None:
                    wait = min(wait, max(0.0, deadline - time.monotonic()))
                    if wait <= 0:
                        return False
                self._cond.wait(timeout=wait)

    def _flush_worker(self, snapshot, reason):
        started = time.monotonic()
        written = existed = 0
        failed = {}
        by_cat = {}
        for key, post in snapshot.items():
            by_cat.setdefault(key[0], []).append((key, post))
        for cid, items in by_cat.items():
            try:
                w, e = self.store.write_posts(
                    cid, [post for _k, post in items])
                written += w; existed += e
            except Exception as e:      # sqlite/OSError: keep in cache
                for key, post in items:
                    failed[key] = post
                self._log(f"ERROR cache flush category {cid}: {e}")
        if existed:
            self.store.adjust_counter(-existed)
        with self._cond:
            if failed:
                for key, post in failed.items():
                    if key not in self._posts:
                        self._posts[key] = post
                        self._topic_ids.setdefault(key[:2], set()).add(key[2])
                        self._bytes += len(json.dumps(
                            post, ensure_ascii=False).encode()) \
                            + self.ENTRY_OVERHEAD
                self.flush_errors += len(failed)
                self._auto_flush_cooldown_until = time.monotonic() + 60
            self._flushing = False
            self._flushing_bytes = 0
            self._flushing_count = 0
            self.flush_count += 1
            self._last_flush_failed = len(failed)
            self.posts_flushed += written
            self.last_flush_at = datetime.now().isoformat(timespec="seconds")
            self.last_flush_posts = written
            self.last_flush_seconds = round(time.monotonic() - started, 2)
            self._cond.notify_all()
        try:
            self.store.flush_counter(force=True)
            self.store.checkpoint()
        except Exception:
            pass
        self._log(f"cache flush done ({reason}): {written:,} posts -> SQLite"
                  + (f", {existed:,} already in DB" if existed else "")
                  + (f", {len(failed):,} FAILED kept in cache" if failed else "")
                  + f" in {self.last_flush_seconds:.1f}s; cache empty, "
                    f"scraping continues")

    def stats(self):
        with self._cond:
            return {
                "cache_posts": len(self._posts),
                "cache_bytes": self._bytes,
                "cache_mb": round(self._bytes / 1048576, 2),
                "cache_cap_mb": round(self.cap_bytes / 1048576, 2),
                "cache_flush_at_mb": round(self.flush_bytes / 1048576, 2),
                "cache_percent": round(
                    100.0 * self._total_bytes_locked() / self.cap_bytes, 2),
                "cache_flushing": self._flushing,
                "cache_flushing_posts": self._flushing_count,
                "cache_flushing_mb": round(self._flushing_bytes / 1048576, 2),
                "cache_flush_count": self.flush_count,
                "posts_flushed": self.posts_flushed,
                "cache_flush_errors": self.flush_errors,
                "last_flush_at": self.last_flush_at,
                "last_flush_reason": self.last_flush_reason,
                "last_flush_posts": self.last_flush_posts,
                "last_flush_seconds": self.last_flush_seconds,
            }


# ------------------------------------------------------------------ proxies
# Keyless public URL-prefix proxies (opt-in only: they are unreliable
# and have returned 401/521 under load before).
CORS_LOL_TEMPLATE = "https://api.cors.lol/?url={url}"
PUBLIC_PROXY_TEMPLATES = [
    "https://api.allorigins.win/raw?url={url}",
    "https://api.codetabs.com/v1/proxy/?quest={url}",
    CORS_LOL_TEMPLATE,
    "https://proxy.cors.dev/{url}",
]

# free.geonix.com publishes HTTP / HTTPS / SOCKS4 / SOCKS5 tables
# (10 rows/page, refreshed in real time). No documented export API, so
# the listing pages are parsed directly. HTTPS there means "supports
# HTTPS sites" (HTTP CONNECT), not TLS to the proxy itself.
GEONIX_BASE = "https://free.geonix.com/en"
GEONIX_TYPES = ("http", "https", "socks5")
_IP_RE = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b")
_PROXY_TYPE_RE = re.compile(r"\b(HTTP|HTTPS|SOCKS4|SOCKS5)\b", re.I)


def _geonix_entry(ip, port, ptype, country=""):
    ptype = str(ptype or "").upper()
    if ptype not in ("HTTP", "HTTPS", "SOCKS5"):
        return None
    try:
        port = int(port)
        octets = [int(x) for x in str(ip).split(".")]
    except (TypeError, ValueError):
        return None
    if len(octets) != 4 or any(not 0 <= x <= 255 for x in octets) \
            or not 1 <= port <= 65535:
        return None
    scheme = "socks5" if ptype == "SOCKS5" else "http"
    return {"proxy": f"{scheme}://{ip}:{port}", "source": "geonix",
            "kind": f"geonix-{ptype.lower()}",
            "country": str(country or "").strip()[:60]}


def parse_geonix_proxies(html, default_type=""):
    """Parse a free.geonix.com listing page into proxy entries.

    Handles the table layout (IP | Port | Country | Type | ...) and
    falls back to ip:port / ip port ... TYPE patterns in page text or
    embedded JSON, so minor markup changes don't break the source.
    SOCKS4 rows are skipped (only HTTP/HTTPS/SOCKS5 are connected).
    """
    found, seen = [], set()

    def add(ip, port, ptype, country=""):
        entry = _geonix_entry(ip, port, ptype, country)
        if entry and entry["proxy"] not in seen:
            seen.add(entry["proxy"])
            found.append(entry)

    try:
        root = parse_dom(html or "")
    except Exception:
        root = None
    if root is not None:
        for row in root.find_all("tr"):
            cells = [c.text() for c in row.children
                     if isinstance(c, Node) and c.tag in ("td", "th")]
            if len(cells) < 2:
                continue
            ip_match = _IP_RE.search(cells[0])
            if not ip_match:
                continue
            port = next((c for c in cells[1:3]
                         if re.fullmatch(r"\d{1,5}", c.strip())), "")
            if not port:
                continue
            type_match = _PROXY_TYPE_RE.search(" ".join(cells))
            country = cells[2] if len(cells) > 2 else ""
            if _PROXY_TYPE_RE.fullmatch(country.strip()):
                country = ""
            add(ip_match.group(0), port,
                type_match.group(1) if type_match else default_type,
                country)
    if found:
        return found
    # Fallback: flattened text / embedded data.
    text = re.sub(r"<[^>]+>", " ", html or "")
    text = html_lib.unescape(re.sub(r"\s+", " ", text))
    for m in re.finditer(
            r"(\d{1,3}(?:\.\d{1,3}){3})[:\s]+(\d{1,5})\b"
            r"(.{0,80}?)\b(HTTP|HTTPS|SOCKS4|SOCKS5)\b", text, re.I):
        add(m.group(1), m.group(2), m.group(4))
    if not found and default_type:
        for m in re.finditer(r"(\d{1,3}(?:\.\d{1,3}){3}):(\d{1,5})\b", text):
            add(m.group(1), m.group(2), default_type)
    return found


def fetch_geonix_proxies(limit=100, timeout=10.0, opener=None):
    """Auto-fetch fresh Geonix proxies across HTTP/HTTPS/SOCKS5 pages.

    Pages are walked per type until `limit` unique proxies are found,
    a page repeats/adds nothing, or a sane page cap is hit. Raises
    only if every page fails; partial results are returned.
    """
    limit = max(1, min(1000, int(limit or 100)))
    opener = opener or urllib.request.build_opener()
    headers = {"User-Agent": USER_AGENT,
               "Accept": "text/html,application/xhtml+xml",
               "Accept-Encoding": "gzip"}
    found, seen, errors = [], set(), []
    max_pages = max(2, (limit // max(1, len(GEONIX_TYPES) * 10)) + 2)
    for ptype in GEONIX_TYPES:
        for page in range(1, max_pages + 1):
            if len(found) >= limit:
                return found[:limit]
            url = f"{GEONIX_BASE}/{ptype}/" + \
                (f"?page={page}" if page > 1 else "")
            try:
                req = urllib.request.Request(url, headers=headers)
                with opener.open(req, timeout=timeout) as r:
                    raw = r.read()
                    if (r.headers.get("Content-Encoding") or "").lower() \
                            == "gzip":
                        raw = gzip.decompress(raw)
                entries = parse_geonix_proxies(
                    raw.decode("utf-8", "replace"), default_type=ptype)
            except Exception as e:
                errors.append(f"{ptype} p{page}: {type(e).__name__}")
                break
            new = [e for e in entries if e["proxy"] not in seen]
            if not new:
                break          # pagination repeated / exhausted
            for entry in new:
                seen.add(entry["proxy"])
                found.append(entry)
    if not found and errors:
        raise RuntimeError("geonix fetch failed: " + "; ".join(errors[:4]))
    return found[:limit]


def _proxy_host_port(proxy):
    from urllib.parse import unquote, urlsplit
    parts = urlsplit(proxy if "://" in proxy else "http://" + proxy)
    return (parts.scheme.lower(), parts.hostname or "", parts.port or 0,
            unquote(parts.username or ""), unquote(parts.password or ""))


def check_proxy_tcp(proxy, timeout=3.0):
    """Cheap health gate: proxy host accepts a TCP connection."""
    _scheme, host, port, _user, _password = _proxy_host_port(proxy)
    if not host or not port:
        return False
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def health_check_proxies(entries, timeout=3.0, workers=32):
    """Keep only TCP-reachable entries (order preserved)."""
    entries = list(entries or [])
    if not entries:
        return [], 0
    with concurrent.futures.ThreadPoolExecutor(
            max_workers=max(1, min(workers, len(entries)))) as pool:
        ok = list(pool.map(
            lambda e: check_proxy_tcp(e["proxy"], timeout), entries))
    return [e for e, good in zip(entries, ok) if good], sum(ok)


def mask_proxy(proxy):
    """scheme://host:port with credentials stripped, safe for UI/logs."""
    from urllib.parse import urlsplit
    if "{url}" in proxy or proxy.endswith("/"):
        return proxy.split("{url}")[0]
    parts = urlsplit(proxy if "://" in proxy else "http://" + proxy)
    return f"{parts.scheme}://{parts.hostname or ''}" + \
        (f":{parts.port}" if parts.port else "")


def _normalise_proxy_entry(item, source="manual"):
    if isinstance(item, dict):
        proxy = str(item.get("proxy") or "").strip()
        if not proxy:
            return None
        return {"proxy": proxy,
                "source": str(item.get("source") or source),
                "kind": str(item.get("kind") or ""),
                "country": str(item.get("country") or "")}
    proxy = str(item or "").strip()
    if not proxy:
        return None
    kind = "public-prefix" if "{url}" in proxy or \
        proxy in PUBLIC_PROXY_TEMPLATES else \
        (proxy.split("://", 1)[0].lower() if "://" in proxy else "http")
    return {"proxy": proxy, "source": source, "kind": kind, "country": ""}


class ProxyPool:
    """Round-robin proxy rotation with per-proxy health/backoff.

    Entries are http(s) proxies (CONNECT, auth in the URL ok),
    socks5:// proxies, or URL-prefix templates containing {url}
    (public proxies). Manual/public/cors.lol entries and auto-fetched
    Geonix entries are kept as separate groups so either can refresh
    or toggle without wiping the other; health survives refreshes.
    A failing proxy cools down 60s, doubling per consecutive failure
    to 30min; success resets it. When every proxy is cooling down the
    caller falls back to a direct request.
    """

    def __init__(self, proxies=(), public=False, cors_lol_api_key="",
                 geonix=()):
        self._lock = threading.Lock()
        self._i = 0
        self._entries = []
        self._base = []
        self._geonix = []
        self.set(proxies, public, cors_lol_api_key, geonix=geonix)

    def _rebuild_locked(self):
        old = {e["proxy"]: e for e in self._entries}
        entries, seen = [], set()
        for item in self._base + self._geonix:
            if item["proxy"] in seen:
                continue
            seen.add(item["proxy"])
            entry = old.get(item["proxy"]) or {
                "ok": 0, "fail": 0, "streak": 0,
                "bad_until": 0.0, "last_error": ""}
            entry.update(item)   # refresh source/kind/country metadata
            entries.append(entry)
        self._entries = entries
        if self._i >= len(entries):
            self._i = 0

    def set(self, proxies=(), public=False, cors_lol_api_key="",
            geonix=None):
        base = [e for e in (_normalise_proxy_entry(p) for p in (proxies or []))
                if e]
        have = {e["proxy"] for e in base}
        if public:
            base += [e for e in (_normalise_proxy_entry(t, "public")
                                 for t in PUBLIC_PROXY_TEMPLATES)
                     if e["proxy"] not in have]
        elif cors_lol_api_key and CORS_LOL_TEMPLATE not in have:
            # A configured key opts cors.lol in on its own, without
            # enabling the other (keyless, unreliable) public proxies.
            base.append(_normalise_proxy_entry(CORS_LOL_TEMPLATE, "public"))
        with self._lock:
            self._base = base
            if geonix is not None:
                self._geonix = [e for e in
                                (_normalise_proxy_entry(g, "geonix")
                                 for g in geonix) if e]
            self._rebuild_locked()

    def set_geonix(self, geonix=()):
        with self._lock:
            self._geonix = [e for e in
                            (_normalise_proxy_entry(g, "geonix")
                             for g in (geonix or [])) if e]
            self._rebuild_locked()

    def __len__(self):
        with self._lock:
            return len(self._entries)

    def count(self, source=None):
        with self._lock:
            if source is None:
                return len(self._entries)
            return sum(1 for e in self._entries
                       if e.get("source") == source)

    def next(self, exclude=()):
        """Next healthy proxy in rotation, or None (use direct)."""
        now = time.monotonic()
        with self._lock:
            n = len(self._entries)
            for _ in range(n):
                entry = self._entries[self._i % n]
                self._i += 1
                if entry["proxy"] in exclude:
                    continue
                if entry["bad_until"] <= now:
                    return entry["proxy"]
        return None

    def has_healthy(self, exclude=()):
        now = time.monotonic()
        with self._lock:
            return any(e["proxy"] not in exclude and e["bad_until"] <= now
                       for e in self._entries)

    def mark_ok(self, proxy):
        with self._lock:
            for e in self._entries:
                if e["proxy"] == proxy:
                    e["ok"] += 1
                    e["streak"] = 0
                    e["bad_until"] = 0.0

    def mark_bad(self, proxy, error=""):
        with self._lock:
            for e in self._entries:
                if e["proxy"] == proxy:
                    e["fail"] += 1
                    e["streak"] += 1
                    cooldown = min(1800.0, 60.0 * (2 ** (e["streak"] - 1)))
                    e["bad_until"] = time.monotonic() + cooldown
                    e["last_error"] = str(error)[:120]
                    return cooldown
        return 0.0

    def stats(self):
        now = time.monotonic()
        with self._lock:
            return [{
                "proxy": mask_proxy(e["proxy"]),
                "source": e.get("source", "manual"),
                "kind": e.get("kind") or "proxy",
                "country": e.get("country", ""),
                "ok": e["ok"], "fail": e["fail"],
                "cooling_down_seconds": round(
                    max(0.0, e["bad_until"] - now), 1),
                "last_error": e["last_error"],
            } for e in self._entries]


# ------------------------------------------------------------------ config
@dataclass
class Config:
    db_root: str = field(default_factory=default_db_root)
    rps: float = 10.0
    cpu_fraction: float = 0.5       # default: 50% CPU
    workers: int = 0                # 0 = derive from cpu_fraction
    queue_size: int = 5000          # max topic jobs queued in pipeline
    mode: str = "backfill"          # backfill | latest
    categories: list = field(default_factory=list)   # [] = all
    max_topics: int = 0             # 0 = unlimited (per run)
    max_category_pages: int = 0     # 0 = unlimited
    timeout: float = 20.0
    retries: int = 4
    fsync: bool = False
    proxies: list = field(default_factory=list)
    public_proxies: bool = False    # keyless public proxies, opt-in
    cors_lol_api_key: str = ""      # CORS_LOL_API_KEY env / UI, never echoed
    geonix_proxies: bool = False    # auto-fetch free.geonix.com, opt-in
    geonix_limit: int = 100         # max Geonix proxies in rotation
    geonix_refresh_seconds: float = 900.0
    cache_mb: float = 5120.0        # RAM cache total: 5GB
    cache_flush_mb: float = 5120.0  # flush ONLY at 5GB / manual button
    fts: bool = True
    colab: bool = False
    auto_flush_seconds: float = 0.0

    @classmethod
    def from_env(cls):
        c = cls()
        c.rps = float(os.environ.get("SCRAPE_RPS", c.rps))
        c.cpu_fraction = float(os.environ.get(
            "SCRAPE_CPU_FRACTION", c.cpu_fraction))
        c.workers = int(os.environ.get("SCRAPE_WORKERS", c.workers))
        c.queue_size = int(os.environ.get("SCRAPE_QUEUE_SIZE", c.queue_size))
        c.mode = os.environ.get("SCRAPE_MODE", c.mode)
        cats = os.environ.get("SCRAPE_CATEGORIES", "")
        c.categories = [int(x) for x in re.split(r"[,\s]+", cats) if x.isdigit()]
        proxies = os.environ.get("PROXY_URLS", "")
        c.proxies = [p.strip() for p in re.split(r"[;,\n]+", proxies) if p.strip()]
        c.public_proxies = os.environ.get(
            "PUBLIC_PROXIES", "").lower() in ("1", "true", "yes", "on")
        c.cors_lol_api_key = os.environ.get("CORS_LOL_API_KEY", "").strip()
        c.geonix_proxies = os.environ.get(
            "GEONIX_PROXIES", "").lower() in ("1", "true", "yes", "on")
        c.geonix_limit = max(1, min(1000, int(os.environ.get(
            "GEONIX_LIMIT", c.geonix_limit))))
        c.geonix_refresh_seconds = max(60.0, float(os.environ.get(
            "GEONIX_REFRESH_SECONDS", c.geonix_refresh_seconds)))
        c.cache_mb = float(os.environ.get(
            "CACHE_MB", os.environ.get("RAM_CACHE_MB", c.cache_mb)))
        c.cache_flush_mb = float(os.environ.get(
            "CACHE_FLUSH_MB", c.cache_flush_mb))
        c.fts = os.environ.get("FTS", "1").lower() not in ("0", "false", "no")
        c.colab = os.environ.get("COLAB", "").lower() in ("1", "true", "yes") or in_colab()
        if c.colab:
            c.db_root = COLAB_DRIVE_ROOT
            c.auto_flush_seconds = 300.0
            c.cache_mb = min(c.cache_mb, 1024.0)
            c.cache_flush_mb = min(c.cache_flush_mb, c.cache_mb)
        c.auto_flush_seconds = float(os.environ.get(
            "AUTO_FLUSH_SECONDS", c.auto_flush_seconds))
        return c

    @property
    def cache_cap_bytes(self):
        return max(1, int(self.cache_mb * 1048576))

    @property
    def cache_flush_bytes(self):
        return max(1, int(min(self.cache_flush_mb, self.cache_mb) * 1048576))

    def effective_workers(self):
        if self.workers and self.workers > 0:
            return max(1, min(256, self.workers))
        cores = os.cpu_count() or 4
        # IO-bound fetch threads, CPU-bound parse/write: ~4 threads per
        # budgeted core keeps 50% CPU busy without oversubscribing.
        return max(2, min(64, int(cores * self.cpu_fraction * 4) or 2))

    def public(self):
        return {"db_root": self.db_root, "rps": self.rps,
                "cpu_fraction": self.cpu_fraction,
                "workers": self.workers,
                "effective_workers": self.effective_workers(),
                "queue_size": self.queue_size, "mode": self.mode,
                "categories": self.categories, "max_topics": self.max_topics,
                "max_category_pages": self.max_category_pages,
                "timeout": self.timeout, "retries": self.retries,
                "fsync": self.fsync, "proxy_count": len(self.proxies),
                "public_proxies": self.public_proxies,
                "cors_lol_api_key_set": bool(self.cors_lol_api_key),
                "geonix_proxies": self.geonix_proxies,
                "geonix_limit": self.geonix_limit,
                "geonix_refresh_seconds": self.geonix_refresh_seconds,
                "cache_mb": self.cache_mb,
                "cache_flush_mb": self.cache_flush_mb, "fts": self.fts, "colab": self.colab, "auto_flush_seconds": self.auto_flush_seconds}


class RateLimiter:
    def __init__(self, rps):
        self._lock = threading.Lock()
        self.rps = max(0.1, float(rps))
        self._next = 0.0

    def set_rps(self, rps):
        with self._lock:
            self.rps = max(0.1, min(1000.0, float(rps)))

    def wait(self, stop):
        while not stop.is_set():
            with self._lock:
                now = time.monotonic()
                slot = max(now, self._next)
                self._next = slot + 1.0 / self.rps
            delay = slot - time.monotonic()
            if delay <= 0:
                return True
            if stop.wait(min(delay, 0.25)):
                return False
            if time.monotonic() >= slot:
                return True
        return False


class KeepAliveFetcher:
    """Thread-local persistent HTTPS connections: keepalive + gzip +
    TCP_NODELAY, so concurrent workers don't pay TLS handshake per page.
    Falls back to urllib when a proxy is configured for that request."""

    def __init__(self, timeout=20.0):
        self.timeout = timeout
        self._local = threading.local()
        self._ctx = ssl.create_default_context()
        self.connections_opened = 0
        self.requests_reused = 0
        self._lock = threading.Lock()

    def _conn(self, host, scheme="https"):
        conns = getattr(self._local, "conns", None)
        if conns is None:
            conns = self._local.conns = {}
        key = (scheme, host)
        conn = conns.get(key)
        if conn is None:
            if scheme == "https":
                conn = http.client.HTTPSConnection(
                    host, timeout=self.timeout, context=self._ctx)
            else:
                conn = http.client.HTTPConnection(host, timeout=self.timeout)
            conn.connect()
            try:
                conn.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
            conns[key] = conn
            with self._lock:
                self.connections_opened += 1
        else:
            with self._lock:
                self.requests_reused += 1
        return conn

    def _drop(self, host, scheme="https"):
        conns = getattr(self._local, "conns", {})
        conn = conns.pop((scheme, host), None)
        if conn:
            try:
                conn.close()
            except Exception:
                pass

    def get(self, url):
        from urllib.parse import urlsplit
        parts = urlsplit(url)
        host, path = parts.netloc, parts.path or "/"
        if parts.query:
            path += "?" + parts.query
        headers = {"User-Agent": USER_AGENT, "Accept-Encoding": "gzip",
                   "Accept": "text/html,application/xhtml+xml",
                   "Connection": "keep-alive"}
        for attempt in (1, 2):   # one transparent reconnect on stale socket
            conn = self._conn(host, parts.scheme)
            try:
                conn.request("GET", path, headers=headers)
                resp = conn.getresponse()
                raw = resp.read()
                if resp.will_close:
                    self._drop(host, parts.scheme)
                if resp.status >= 400:
                    raise urllib.error.HTTPError(
                        url, resp.status, resp.reason, resp.headers, None)
                if (resp.getheader("Content-Encoding") or "").lower() == "gzip":
                    raw = gzip.decompress(raw)
                return raw.decode("utf-8", "replace")
            except urllib.error.HTTPError:
                raise
            except (http.client.HTTPException, OSError):
                self._drop(host, parts.scheme)
                if attempt == 2:
                    raise

    def stats(self):
        with self._lock:
            return {"connections_opened": self.connections_opened,
                    "requests_reused_connection": self.requests_reused}


# ----------------------------------------------------------------- scraper
class Scraper:
    def __init__(self, config=None, fetcher=None):
        self.config = config or Config.from_env()
        self.store = SqliteStore(self.config.db_root, self.config.fsync, self.config.fts)
        self.limiter = RateLimiter(self.config.rps)
        self._fetcher = fetcher
        self._http = KeepAliveFetcher(self.config.timeout)
        self._stop = threading.Event()
        self._thread = None
        self._lock = threading.Lock()
        self.proxies = ProxyPool(self.config.proxies,
                                 self.config.public_proxies,
                                 self.config.cors_lol_api_key)
        self._fetch_local = threading.local()
        self._geonix_stop = threading.Event()
        self._geonix_thread = None
        self._geonix_generation = 0
        self._geonix_state = {
            "enabled": self.config.geonix_proxies, "count": 0,
            "fetched": 0, "healthy": 0, "last_fetch_at": "",
            "last_error": "", "refreshing": False}
        self.logs = deque(maxlen=200)
        self.errors = deque(maxlen=50)
        self.cache = RamCache(self.store, self.config.cache_cap_bytes,
                              self.config.cache_flush_bytes, log=self.log)
        self._reset_stats()
        self.categories = []
        self._blocked_until = 0.0
        self._block_streak = 0
        self._jobs = None
        self.disk_count = None
        self.store.load_counter()   # show resumed total in UI pre-start
        if self.config.geonix_proxies:
            self._start_geonix_refresh()

    def _reset_stats(self):
        self.stats = {
            "running": False, "phase": "idle", "started_at": "",
            "finished_at": "", "requests": 0, "request_errors": 0,
            "posts_written": 0, "posts_skipped_existing": 0,
            "topics_seen": 0, "topics_done": 0, "topics_skipped_complete": 0,
            "categories_done": 0, "categories_total": 0,
            "current_category": None, "current_topic": None,
            "bytes_written": 0, "last_error": "", "queue_depth": 0,
            "block_streak": 0, "blocked_for_seconds": 0,
        }
        self._req_times = deque(maxlen=2000)
        self._write_times = deque(maxlen=5000)

    # -- logging / stats -------------------------------------------------
    def log(self, msg):
        line = f"{datetime.now().strftime('%H:%M:%S')} {msg}"
        self.logs.append(line)
        print(line, flush=True)

    def _err(self, msg):
        self.errors.append(msg)
        with self._lock:
            self.stats["last_error"] = msg
            self.stats["request_errors"] += 1
        self.log("ERROR " + msg)

    def _bump(self, key, n=1):
        with self._lock:
            self.stats[key] += n

    def snapshot(self):
        now = time.monotonic()
        with self._lock:
            s = dict(self.stats)
            req = [t for t in self._req_times if now - t <= 10]
            writes = [t for t in self._write_times if now - t <= 10]
        s["queue_depth"] = self._jobs.qsize() if self._jobs else 0
        s["block_streak"] = self._block_streak
        s["blocked_for_seconds"] = round(
            max(0.0, self._blocked_until - now), 1)
        self.store.maybe_flush_counter()   # file catches up when UI polls
        counter = self.store.counter_value()
        if counter is None:     # db root changed / not started yet
            counter = SqliteStore(self.config.db_root).read_counter_file()
        s.update({
            "counter_total": counter or 0,
            "counter_path": str(Path(self.config.db_root) / "counter.txt"),
            "config": self.config.public(),
            "measured_rps": round(len(req) / 10, 2),
            "posts_per_second": round(len(writes) / 10, 2),
            "categories": self.categories,
            "disk_count": self.disk_count,
            "logs": list(self.logs)[-60:],
            "errors": list(self.errors)[-20:],
            "layout": "<db-root>/<category>.db (SQLite per category)",
            "http": self._http.stats(),
            "proxies": self.proxies.stats(),
            "proxy_count": len(self.proxies),
            "geonix": dict(self._geonix_state,
                           enabled=self.config.geonix_proxies,
                           count=self.proxies.count("geonix"),
                           limit=self.config.geonix_limit,
                           refresh_seconds=
                           self.config.geonix_refresh_seconds),
        })
        s.update(self.cache.stats())
        return s

    # -- Geonix auto-fetch -------------------------------------------------
    def _start_geonix_refresh(self):
        if self._geonix_thread and self._geonix_thread.is_alive():
            return
        self._geonix_generation += 1
        generation = self._geonix_generation
        stop = threading.Event()
        self._geonix_stop = stop
        self._geonix_thread = threading.Thread(
            target=self._geonix_loop, args=(generation, stop), daemon=True,
            name="geonix-refresh")
        self._geonix_thread.start()

    def _stop_geonix_refresh(self):
        self._geonix_generation += 1
        self._geonix_stop.set()
        self.proxies.set_geonix(())
        self._geonix_state.update(count=0, refreshing=False)

    def _geonix_loop(self, generation, stop):
        while not stop.is_set() and self.config.geonix_proxies \
                and generation == self._geonix_generation:
            self.refresh_geonix_now(generation)
            if stop.wait(max(60.0, self.config.geonix_refresh_seconds)):
                break

    def refresh_geonix_now(self, generation=None):
        """Fetch + TCP-health-check Geonix proxies into the rotation."""
        if generation is None:
            generation = self._geonix_generation
        self._geonix_state["refreshing"] = True
        try:
            entries = fetch_geonix_proxies(
                limit=self.config.geonix_limit,
                timeout=min(15.0, max(3.0, self.config.timeout)))
            healthy, healthy_count = health_check_proxies(entries)
            if generation != self._geonix_generation \
                    or not self.config.geonix_proxies:
                return False
            if entries and not healthy:
                raise RuntimeError(
                    f"geonix: {len(entries)} fetched, none TCP-reachable; "
                    "keeping previous rotation")
            self.proxies.set_geonix(healthy)
            self._geonix_state.update(
                count=len(healthy), fetched=len(entries),
                healthy=healthy_count,
                last_fetch_at=datetime.now().isoformat(timespec="seconds"),
                last_error="")
            self.log(f"geonix proxies refreshed: {healthy_count}/"
                     f"{len(entries)} TCP-reachable in rotation "
                     f"(HTTP/HTTPS/SOCKS5, refresh every "
                     f"{self.config.geonix_refresh_seconds:.0f}s)")
            return True
        except Exception as e:
            self._geonix_state["last_error"] = \
                f"{type(e).__name__}: {e}"[:200]
            self.log(f"geonix proxy refresh failed: {e}")
            return False
        finally:
            self._geonix_state["refreshing"] = False

    # -- fetching ---------------------------------------------------------
    def _fetch_via_socks5(self, url, proxy, headers):
        """Stdlib SOCKS5 (no-auth or user/pass) + TLS + HTTP GET."""
        from urllib.parse import urlsplit
        _scheme, phost, pport, user, password = _proxy_host_port(proxy)
        target = urlsplit(url)
        thost = target.hostname or ""
        tport = target.port or (443 if target.scheme == "https" else 80)
        if not phost or not pport or not thost:
            raise ValueError(f"bad socks5 proxy/target: {proxy} {url}")
        timeout = self.config.timeout
        sock = socket.create_connection((phost, pport), timeout=timeout)
        try:
            sock.settimeout(timeout)
            methods = b"\x00\x02" if user else b"\x00"
            sock.sendall(b"\x05" + bytes([len(methods)]) + methods)
            reply = sock.recv(2)
            if len(reply) != 2 or reply[0] != 5 or reply[1] == 0xFF:
                raise OSError("socks5: no acceptable auth method")
            if reply[1] == 2:
                u, p = user.encode(), password.encode()
                sock.sendall(b"\x01" + bytes([len(u)]) + u
                             + bytes([len(p)]) + p)
                auth = sock.recv(2)
                if len(auth) != 2 or auth[1] != 0:
                    raise OSError("socks5: authentication failed")
            host_bytes = thost.encode("idna")
            sock.sendall(b"\x05\x01\x00\x03" + bytes([len(host_bytes)])
                         + host_bytes + tport.to_bytes(2, "big"))
            head = sock.recv(4)
            if len(head) != 4 or head[0] != 5 or head[1] != 0:
                raise OSError(f"socks5: connect failed "
                              f"(code {head[1] if len(head) > 1 else '?'})")
            atyp = head[3]
            if atyp == 1:
                sock.recv(4)
            elif atyp == 3:
                sock.recv(sock.recv(1)[0])
            elif atyp == 4:
                sock.recv(16)
            sock.recv(2)                    # bound port
            if target.scheme == "https":
                sock = ssl.create_default_context().wrap_socket(
                    sock, server_hostname=thost)
                sock.settimeout(timeout)
            path = target.path or "/"
            if target.query:
                path += "?" + target.query
            lines = [f"GET {path} HTTP/1.1", f"Host: {thost}",
                     "Connection: close"] + \
                [f"{k}: {v}" for k, v in headers.items()]
            sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode())
            chunks = []
            while True:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                chunks.append(chunk)
        finally:
            try:
                sock.close()
            except OSError:
                pass
        raw = b"".join(chunks)
        header_blob, _, body = raw.partition(b"\r\n\r\n")
        status_line = header_blob.split(b"\r\n", 1)[0].decode(
            "iso-8859-1", "replace")
        m = re.match(r"HTTP/\d(?:\.\d)?\s+(\d{3})", status_line)
        code = int(m.group(1)) if m else 0
        resp_headers = {}
        for line in header_blob.split(b"\r\n")[1:]:
            if b":" in line:
                k, v = line.split(b":", 1)
                resp_headers[k.decode("iso-8859-1").strip().lower()] = \
                    v.decode("iso-8859-1").strip()
        if resp_headers.get("transfer-encoding", "").lower() == "chunked":
            decoded, rest = b"", body
            while rest:
                size_line, _, rest = rest.partition(b"\r\n")
                try:
                    size = int(size_line.split(b";")[0], 16)
                except ValueError:
                    break
                if size == 0:
                    break
                decoded += rest[:size]
                rest = rest[size + 2:]
            body = decoded
        if resp_headers.get("content-encoding", "").lower() == "gzip" \
                and body:
            body = gzip.decompress(body)
        if code >= 400 or not code:
            raise urllib.error.HTTPError(
                url, code or 502, status_line, resp_headers,
                io.BytesIO(body))
        return body.decode("utf-8", "replace")

    def _fetch_via_proxy(self, url, proxy):
        from urllib.parse import quote
        headers = {"User-Agent": USER_AGENT, "Accept-Encoding": "gzip",
                   "Accept": "text/html,application/xhtml+xml"}
        if proxy == CORS_LOL_TEMPLATE and self.config.cors_lol_api_key:
            # cors.lol docs: X-API-Key header (recommended over ?key=,
            # which would leak the key into URLs/logs).
            headers["X-API-Key"] = self.config.cors_lol_api_key
        if proxy.lower().startswith(("socks5://", "socks5h://")):
            return self._fetch_via_socks5(url, proxy, headers)
        if "{url}" in proxy:            # public URL-prefix proxy
            target = proxy.replace("{url}", quote(url, safe=""))
            opener = urllib.request.build_opener()
        elif proxy in PUBLIC_PROXY_TEMPLATES:   # prefix, no placeholder
            target = proxy + url
            opener = urllib.request.build_opener()
        else:                           # http(s) CONNECT proxy, auth ok
            target = url
            opener = urllib.request.build_opener(
                urllib.request.ProxyHandler({"http": proxy, "https": proxy}))
        req = urllib.request.Request(target, headers=headers)
        with opener.open(req, timeout=self.config.timeout) as r:
            raw = r.read()
            if (r.headers.get("Content-Encoding") or "").lower() == "gzip":
                raw = gzip.decompress(raw)
            return raw.decode("utf-8", "replace")

    def _fetch_once(self, url, tried=None):
        """One attempt. Rotates proxies; direct only when no proxy is
        configured/healthy. Returns (html, proxy_or_None)."""
        self._fetch_local.proxy = None
        if self._fetcher:
            return self._fetcher(url), None
        proxy = self.proxies.next(exclude=tried or ())
        self._fetch_local.proxy = proxy
        if tried is not None and proxy is not None:
            tried.add(proxy)
        if not proxy:
            self._http.timeout = self.config.timeout
            return self._http.get(url), None   # keepalive + gzip pipeline
        try:
            html = self._fetch_via_proxy(url, proxy)
        except Exception as e:
            code = getattr(e, "code", "")
            cooldown = self.proxies.mark_bad(
                proxy, f"HTTP {code}" if code else type(e).__name__)
            self.log(f"proxy {mask_proxy(proxy)} failed "
                     f"({f'HTTP {code}' if code else type(e).__name__}), "
                     f"cooling down {cooldown:.0f}s, rotating")
            raise
        self.proxies.mark_ok(proxy)
        return html, proxy

    def _note_block(self, code, url):
        """Adaptive global cooldown: 30s doubling to 300s cap on
        repeated 401/403/429/521; one extension per cooldown window so
        16 workers hitting the same block don't multiply it."""
        now = time.monotonic()
        with self._lock:
            if now < self._blocked_until:
                return max(1.0, self._blocked_until - now)
            self._block_streak += 1
            wait = min(300.0, 30.0 * (2 ** (self._block_streak - 1)))
            self._blocked_until = now + wait
        self._err(f"HTTP {code} {url} (adaptive cooldown {wait:.0f}s, "
                  f"streak {self._block_streak}; 401/521 usually means "
                  f"the IP/VPN is blocked)")
        return wait

    def fetch(self, url):
        """Rate-limited fetch, proxy rotation, adaptive backoff.

        A proxy failure (incl. 401/521 through that proxy) cools that
        proxy down and rotates to the next one immediately; the global
        cooldown only applies to direct requests, or once every proxy
        is cooling down. None on give-up.
        """
        delay = 1.0
        attempt = blocks = 0
        tried_proxies = set()
        # Rotate past bad proxies, but cap turns per request: a
        # 100-entry Geonix pool must not stall one page for minutes.
        # Cooldowns carry health to the next request either way.
        max_attempts = max(1, self.config.retries) + \
            min(len(self.proxies), 24)
        while attempt < max_attempts and blocks <= 20:
            cooldown = self._blocked_until - time.monotonic()
            if cooldown > 0 and self._stop.wait(min(cooldown, 5)):
                return None
            if cooldown > 0:
                continue
            if self._stop.is_set() or not self.limiter.wait(self._stop):
                return None
            attempt += 1
            with self._lock:
                self.stats["requests"] += 1
                self._req_times.append(time.monotonic())
            try:
                result, _proxy = self._fetch_once(url, tried_proxies)
                with self._lock:
                    self._block_streak = 0
                return result
            except urllib.error.HTTPError as e:
                via_proxy = bool(getattr(self._fetch_local, "proxy", None))
                if e.code == 404 and not via_proxy:
                    return None
                if via_proxy:
                    # Already cooled down in _fetch_once; rotate on.
                    if self.proxies.has_healthy(exclude=tried_proxies):
                        continue
                    if e.code == 404:
                        return None
                    # All proxies tried: fall through to direct next
                    # attempt (tried set keeps them excluded).
                    tried_proxies = set(tried_proxies)
                    if attempt < max_attempts:
                        continue
                if e.code in (401, 403, 429, 521):
                    blocks += 1
                    wait = self._note_block(e.code, url)
                    if attempt >= max_attempts:
                        return None     # cooldown pauses later fetches
                    if self._stop.wait(min(wait, 5)):
                        return None
                    continue
                self._err(f"HTTP {e.code} {url} (retry in {delay:.0f}s)")
                if self._stop.wait(delay):
                    return None
                delay = min(delay * 2, 30)
            except Exception as e:  # network, timeout, proxy, decode
                via_proxy = bool(getattr(self._fetch_local, "proxy", None))
                if via_proxy and self.proxies.has_healthy(exclude=tried_proxies):
                    continue            # rotate, no global penalty
                self._err(f"{type(e).__name__}: {e} {url}")
                if self._stop.wait(delay):
                    return None
                delay = min(delay * 2, 30)
        return None

    # -- work -------------------------------------------------------------
    def _auto_flush_loop(self):
        interval = max(10.0, float(self.config.auto_flush_seconds))
        while not self._stop.wait(interval):
            if not self.stats["running"]:
                return
            if self.cache.flush_async("colab-auto"):
                self.log("auto-flush to Drive started")
            else:
                try:
                    self.store.flush_counter(force=True)
                    self.store.checkpoint()
                except Exception:
                    pass

    def _scrape_topic(self, topic):
        cid, tid = topic["category_id"], topic["id"]
        expected = int(topic.get("replies") or 0) + 1
        # Already have = on disk OR still in the RAM cache.
        existing = self.store.existing_ids(cid, tid) | \
            self.cache.topic_ids(cid, tid)
        if self.config.mode == "backfill" and len(existing) >= expected:
            self._bump("topics_skipped_complete")
            self._bump("posts_skipped_existing", len(existing))
            self._bump("topics_done")
            return
        with self._lock:
            self.stats["current_category"] = cid
            self.stats["current_topic"] = tid
        pages = max(1, (expected + 19) // 20)
        if self.config.mode == "latest":
            page_numbers = [pages]
        else:
            page_numbers = list(range(1, pages + 1))
        title = topic.get("title", "")
        for page in page_numbers:
            if self._stop.is_set():
                return
            html = self.fetch(f"{BASE}/discuss/topic/{tid}/?page={page}")
            if html is None:
                continue
            if page == 1 and not title:
                title = parse_topic_title(html)
            if page == 1 and self.config.mode == "backfill":
                # Trust the topic's own pagination over the reply count.
                real_pages = max_page(html)
                if real_pages > pages:
                    page_numbers.extend(range(pages + 1, real_pages + 1))
                    pages = real_pages
            for post in parse_posts(html, tid, cid, page):
                if post["id"] in existing:
                    self._bump("posts_skipped_existing")
                    continue
                post["topic_title"] = title
                post["topic_author"] = topic.get("author", "")
                post["scraped_at"] = datetime.now(timezone.utc).isoformat()
                # RAM cache only; disk happens on flush (5GB/manual/
                # stop safety). Never auto-flush below 5GB. counter.txt increments live inside add().
                if self.cache.add(post, stop=self._stop):
                    existing.add(post["id"])
                    self._bump("posts_written")   # = posts cached, run
                    with self._lock:
                        self._write_times.append(time.monotonic())
                        self.stats["bytes_written"] += len(
                            json.dumps(post, ensure_ascii=False))
                else:
                    self._bump("posts_skipped_existing")
        self._bump("topics_done")

    def _run(self):
        cfg = self.config
        if self.cache.stats()["cache_posts"] or \
                self.cache.stats()["cache_flushing"]:
            self.log("flushing leftover RAM cache before start…")
            self.cache.flush_sync("before start")
        self.store = SqliteStore(cfg.db_root, cfg.fsync, cfg.fts)
        self.cache.store = self.store
        self.cache.set_limits(cfg.cache_cap_bytes, cfg.cache_flush_bytes)
        self.proxies.set(cfg.proxies, cfg.public_proxies,
                         cfg.cors_lol_api_key)
        with self._lock:
            self.stats.update(running=True, phase="categories",
                              started_at=datetime.now().isoformat(),
                              finished_at="")
        try:
            self.store.root.mkdir(parents=True, exist_ok=True)
            migrated = self.store.migrate_legacy(log=self.log)
            if migrated:
                self.log(f"legacy JSONL migrated: {migrated:,} posts")
            total = self.store.ensure_counter()
            if cfg.auto_flush_seconds:
                threading.Thread(target=self._auto_flush_loop, daemon=True, name="auto-flush").start()
                self.log(f"auto-flush every {cfg.auto_flush_seconds:.0f}s -> {self.store.root}")
            self.log(f"db root {self.store.root} "
                     f"layout <category>.db per category (SQLite)")
            self.log(f"counter.txt total {total:,} "
                     f"(resumed from {self.store.counter_source})")
            self.log(f"RAM cache {cfg.cache_mb:.0f} MB total, flush to "
                     f"disk at {cfg.cache_flush_mb:.0f} MB / manual / stop; "
                     f"{len(self.proxies)} proxies in rotation"
                     + (" (incl. public)" if cfg.public_proxies else "")
                     + (" (incl. cors.lol, key set)"
                        if cfg.cors_lol_api_key and not cfg.public_proxies
                        else "")
                     + (f" (incl. {self.proxies.count('geonix')} geonix)"
                        if cfg.geonix_proxies else ""))
            html = self.fetch(f"{BASE}/discuss/")
            cats = parse_categories(html) if html else []
            if cfg.categories:
                wanted = set(cfg.categories)
                cats = [c for c in cats if c["id"] in wanted] or [
                    {"id": c, "name": str(c), "topic_count": 0,
                     "post_count": 0} for c in cfg.categories]
            if not cats:
                self._err("no categories found (blocked or offline?)")
                return
            self.categories = [dict(c, done=False, topics_seen=0)
                               for c in cats]
            with self._lock:
                self.stats["categories_total"] = len(cats)
                self.stats["phase"] = "scraping"
            jobs = queue.Queue(maxsize=max(8, cfg.queue_size))
            self._jobs = jobs
            seen_topics = 0
            queued_topics = set()
            seen_lock = threading.Lock()

            def worker():
                while True:
                    topic = jobs.get()
                    try:
                        if topic is None:
                            return
                        if not self._stop.is_set():
                            self._scrape_topic(topic)
                    except Exception as e:
                        self._err(f"topic worker: {type(e).__name__}: {e}")
                    finally:
                        jobs.task_done()

            workers = [threading.Thread(target=worker, daemon=True,
                                        name=f"scraper-{i}")
                       for i in range(cfg.effective_workers())]
            for w in workers:
                w.start()
            try:
                for cat in self.categories:
                    if self._stop.is_set():
                        break
                    cid = cat["id"]
                    with self._lock:
                        self.stats["current_category"] = cid
                    self.log(f"category {cid} {cat['name']}")
                    page = 1
                    while not self._stop.is_set():
                        if cfg.max_category_pages and page > cfg.max_category_pages:
                            break
                        if cfg.mode == "latest" and page > 1:
                            break
                        html = self.fetch(
                            f"{BASE}/discuss/{cid}/?page={page}")
                        if html is None:
                            break
                        topics = parse_topic_list(html, cid)
                        if not topics:
                            break
                        for topic in topics:
                            if self._stop.is_set():
                                break
                            if topic["id"] in queued_topics:
                                continue
                            queued_topics.add(topic["id"])
                            with seen_lock:
                                if cfg.max_topics and seen_topics >= cfg.max_topics:
                                    break
                                seen_topics += 1
                            self._bump("topics_seen")
                            cat["topics_seen"] += 1
                            jobs.put(topic)
                        if cfg.max_topics and seen_topics >= cfg.max_topics:
                            break
                        if page >= max_page(html):
                            break
                        page += 1
                    cat["done"] = not self._stop.is_set()
                    if cat["done"]:
                        self._bump("categories_done")
                    if cfg.max_topics and seen_topics >= cfg.max_topics:
                        break
            finally:
                jobs.join()
                self._jobs = None
                for _ in workers:
                    jobs.put(None)
                for w in workers:
                    w.join(timeout=5)
            self.log("stopped, flushing cache" if self._stop.is_set()
                     else "scraping finished, flushing cache")
        except Exception as e:
            self._err(f"fatal {type(e).__name__}: {e}")
        finally:
            # Stop/finish: empty the RAM cache to disk, always.
            try:
                with self._lock:
                    self.stats["phase"] = "flushing cache"
                self.cache.flush_sync(
                    "stop" if self._stop.is_set() else "finished")
            except Exception as e:
                self._err(f"cache flush failed: {e}")
            try:
                self.store.flush_counter(force=True)
            except OSError as e:
                self._err(f"counter.txt flush failed: {e}")
            with self._lock:
                self.stats.update(running=False, phase="idle",
                                  finished_at=datetime.now().isoformat())

    # -- control ------------------------------------------------------------
    def start(self):
        if self._thread and self._thread.is_alive():
            return False
        self._stop.clear()
        keep = (self.stats["posts_written"],)
        self._reset_stats()
        self._thread = threading.Thread(target=self._run, daemon=True,
                                        name="scraper-main")
        self._thread.start()
        return True

    def stop(self):
        self._stop.set()
        try:
            self.store.flush_counter(force=True)
        except OSError:
            pass
        if not (self._thread and self._thread.is_alive()):
            # Idle but posts still cached: empty cache to disk now.
            # (While running, _run's finally flushes after workers end.)
            self.cache.flush_async("stop")
        return True

    def flush_cache(self):
        """UI button: push RAM cache to files now, empty it, continue."""
        started = self.cache.flush_async("manual")
        if not started:
            self.log("cache flush requested: nothing cached / already "
                     "flushing")
        return started

    def update_config(self, data):
        cfg = self.config
        if "rps" in data:
            cfg.rps = max(0.1, min(1000.0, float(data["rps"])))
            self.limiter.set_rps(cfg.rps)       # live
        if "workers" in data:
            cfg.workers = max(0, min(256, int(data["workers"])))
        if "cpu_fraction" in data:
            cfg.cpu_fraction = max(0.05, min(1.0, float(data["cpu_fraction"])))
        if "queue_size" in data:
            cfg.queue_size = max(8, min(100000, int(data["queue_size"])))
        if "mode" in data and data["mode"] in ("backfill", "latest"):
            cfg.mode = data["mode"]
        if "db_root" in data and str(data["db_root"]).strip():
            cfg.db_root = str(data["db_root"]).strip()
            if not self.stats["running"] and \
                    not self.cache.stats()["cache_posts"]:
                self.store = SqliteStore(cfg.db_root, cfg.fsync, cfg.fts)
                self.cache.store = self.store
                self.store.load_counter()
        if "categories" in data:
            raw = data["categories"]
            if isinstance(raw, str):
                raw = re.split(r"[,\s]+", raw)
            cfg.categories = [int(x) for x in raw if str(x).isdigit()]
        for key in ("max_topics", "max_category_pages", "retries"):
            if key in data:
                setattr(cfg, key, max(0, int(data[key])))
        if "timeout" in data:
            cfg.timeout = max(1.0, float(data["timeout"]))
        if "fsync" in data:
            cfg.fsync = bool(data["fsync"])
        if "proxies" in data:
            raw = data["proxies"]
            if isinstance(raw, str):
                raw = re.split(r"[;,\n]+", raw)
            cfg.proxies = [str(p).strip() for p in raw if str(p).strip()]
        if "public_proxies" in data:
            cfg.public_proxies = bool(data["public_proxies"])
        if "cors_lol_api_key" in data:
            # Blank keeps the existing key (UI never shows it back, so
            # Apply must not wipe it); send null/false to clear it.
            value = data["cors_lol_api_key"]
            if value is None or value is False:
                cfg.cors_lol_api_key = ""
            elif str(value).strip():
                cfg.cors_lol_api_key = str(value).strip()
        if any(k in data for k in
               ("proxies", "public_proxies", "cors_lol_api_key")):
            self.proxies.set(cfg.proxies, cfg.public_proxies,
                             cfg.cors_lol_api_key)   # live, keeps geonix
        if "geonix_limit" in data:
            cfg.geonix_limit = max(1, min(1000, int(data["geonix_limit"])))
        if "geonix_refresh_seconds" in data:
            cfg.geonix_refresh_seconds = max(
                60.0, float(data["geonix_refresh_seconds"]))
        if "geonix_proxies" in data:
            enabled = bool(data["geonix_proxies"])
            if enabled and not cfg.geonix_proxies:
                cfg.geonix_proxies = True
                self._geonix_state["enabled"] = True
                self._start_geonix_refresh()       # fetch now, async
            elif not enabled and cfg.geonix_proxies:
                cfg.geonix_proxies = False
                self._geonix_state["enabled"] = False
                self._stop_geonix_refresh()
            elif enabled:
                self._start_geonix_refresh()
        if "cache_mb" in data:
            cfg.cache_mb = max(0.001, min(65536.0, float(data["cache_mb"])))
        if "cache_flush_mb" in data:
            cfg.cache_flush_mb = max(
                0.001, min(65536.0, float(data["cache_flush_mb"])))
        if "auto_flush_seconds" in data:
            cfg.auto_flush_seconds = max(0.0, float(data["auto_flush_seconds"]))
        if "fts" in data:
            cfg.fts = bool(data["fts"])
        if "cache_mb" in data or "cache_flush_mb" in data:
            cfg.cache_flush_mb = min(cfg.cache_flush_mb, cfg.cache_mb)
            self.cache.set_limits(cfg.cache_cap_bytes,
                                  cfg.cache_flush_bytes)        # live
        return cfg.public()

    def count_disk(self):
        _s = SqliteStore(self.config.db_root)
        _s.migrate_legacy(log=self.log)
        self.disk_count = _s.count_all()
        cached = self.cache.stats()["cache_posts"]
        if not self.stats["running"] and not cached:
            # Recount is authoritative: repair any counter.txt drift.
            # (Skipped while posts sit in RAM: disk count excludes them.)
            self.store = SqliteStore(self.config.db_root, self.config.fsync, self.config.fts)
            self.cache.store = self.store
            self.store.set_counter(self.disk_count["posts"])
        elif cached:
            self.log(f"counted {self.disk_count['posts']:,} posts in SQLite; "
                     f"{cached:,} more in RAM cache, counter.txt left as is")
        return self.disk_count


def main(argv=None):
    p = argparse.ArgumentParser(description="Scratch forum SQLite scraper")
    p.add_argument("--db-root", default=default_db_root(),
                   help="default C:/db on Windows, ./db elsewhere")
    p.add_argument("--rps", type=float, default=10)
    p.add_argument("--workers", type=int, default=0,
                   help="0 = derive from --cpu-fraction")
    p.add_argument("--cpu-fraction", type=float, default=0.5)
    p.add_argument("--queue-size", type=int, default=5000)
    p.add_argument("--mode", choices=("backfill", "latest"),
                   default="backfill")
    p.add_argument("--category", action="append", type=int, default=[])
    p.add_argument("--max-topics", type=int, default=0)
    p.add_argument("--max-category-pages", type=int, default=0)
    p.add_argument("--cache-mb", type=float, default=None,
                   help="RAM cache total MB (default 5120 = 5GB)")
    p.add_argument("--cache-flush-mb", type=float, default=None,
                   help="flush cache to disk at this MB (default 5120 = 5GB)")
    p.add_argument("--proxies", default="",
                   help="comma/semicolon separated http://host:port list")
    p.add_argument("--public-proxies", action="store_true",
                   help="also rotate keyless public proxies (unreliable)")
    p.add_argument("--geonix-proxies", action="store_true",
                   help="auto-fetch free.geonix.com HTTP/HTTPS/SOCKS5 "
                        "proxies into the rotation (health-checked)")
    p.add_argument("--geonix-limit", type=int, default=None,
                   help="max Geonix proxies in rotation (default 100)")
    p.add_argument("--ui", action="store_true", help="serve the UI instead")
    p.add_argument("--port", type=int, default=8010)
    p.add_argument("--count", action="store_true",
                   help="migrate legacy JSONL, count DB posts, exit")
    p.add_argument("--migrate", action="store_true",
                   help="migrate legacy JSONL into SQLite and exit")
    p.add_argument("--colab", action="store_true",
                   help="Drive mode: /content/drive/MyDrive/scratch-forum-db, auto-flush 5min")
    p.add_argument("--auto-flush-seconds", type=float, default=None)
    p.add_argument("--no-fts", action="store_true")
    a = p.parse_args(argv)
    cfg = Config.from_env()
    cfg.db_root, cfg.rps, cfg.workers = a.db_root, a.rps, a.workers
    cfg.cpu_fraction, cfg.queue_size = a.cpu_fraction, a.queue_size
    cfg.mode, cfg.categories = a.mode, a.category
    cfg.max_topics, cfg.max_category_pages = a.max_topics, a.max_category_pages
    if a.cache_mb:
        cfg.cache_mb = a.cache_mb
    if a.cache_flush_mb:
        cfg.cache_flush_mb = a.cache_flush_mb
    cfg.cache_flush_mb = min(cfg.cache_flush_mb, cfg.cache_mb)
    if a.proxies:
        cfg.proxies = [x.strip() for x in re.split(r"[;,\n]+", a.proxies)
                       if x.strip()]
    if a.public_proxies:
        cfg.public_proxies = True
    if a.geonix_proxies:
        cfg.geonix_proxies = True
    if a.geonix_limit:
        cfg.geonix_limit = max(1, min(1000, a.geonix_limit))
    if a.colab:
        cfg.colab = True
        cfg.db_root = COLAB_DRIVE_ROOT
        cfg.auto_flush_seconds = 300.0
        cfg.cache_mb = min(cfg.cache_mb, 1024.0)
        cfg.cache_flush_mb = min(cfg.cache_flush_mb, cfg.cache_mb)
    if a.auto_flush_seconds is not None:
        cfg.auto_flush_seconds = a.auto_flush_seconds
    if a.no_fts:
        cfg.fts = False
    scraper = Scraper(cfg)
    if a.migrate:
        scraper.store.root.mkdir(parents=True, exist_ok=True)
        print(f"migrated {scraper.store.migrate_legacy()} legacy posts")
        print(json.dumps(scraper.count_disk(), indent=2))
        return 0
    if a.count:
        print(json.dumps(scraper.count_disk(), indent=2))
        return 0
    if a.ui:
        from scraper_ui import serve
        serve(scraper, port=a.port)
        return 0
    try:
        scraper.start()
        while scraper._thread and scraper._thread.is_alive():
            scraper._thread.join(0.5)
    except KeyboardInterrupt:
        scraper.stop()
        print("stopping… existing files are the resume state")
    return 0


if __name__ == "__main__":
    # PyInstaller/multiprocessing helper re-exec guard (Windows binary).
    if any("multiprocessing" in x or "tracker_fd" in x for x in sys.argv):
        sys.exit(0)
    raise SystemExit(main())
