"""Scratch forum scraper: filesystem only, no database.

Layout (exactly):
    <db-root>/<category-id>/<topic-id>/<post-id>.jsonl

Default db-root is C:/db on Windows, ./db elsewhere. Each .jsonl file
contains one JSON object on one line. Resume is by existing files: a
topic whose folder already holds replies+1 post files is skipped
without any network request; individual existing post files are never
rewritten in backfill mode.
"""
from __future__ import annotations

import argparse
import gzip
import http.client
import socket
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


def default_db_root() -> str:
    env = os.environ.get("DB_ROOT") or os.environ.get("SCRAPER_DB_ROOT")
    if env:
        return env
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
class FileStore:
    """One file per post: <root>/<category>/<topic>/<post>.jsonl

    Plus <root>/counter.txt: live total posts indexed, one integer.
    Resumed from on start (never recounted unless the file is missing
    or unreadable, when it is seeded once from the files on disk).
    """

    COUNTER_FLUSH_SECONDS = 0.1   # file lags memory by at most this

    def __init__(self, root, fsync=False):
        self.root = Path(root)
        self.fsync = fsync
        self._dirs = set()
        self._lock = threading.Lock()
        self._counter = None            # None = not loaded yet
        self._counter_lock = threading.Lock()
        self._counter_dirty = False
        self._counter_flushed_at = 0.0
        self.counter_source = ""        # file | counted | new

    # -- counter.txt ------------------------------------------------------
    @property
    def counter_path(self):
        return self.root / "counter.txt"

    def read_counter_file(self):
        """Integer in counter.txt, or None if missing/unreadable."""
        try:
            return max(0, int(self.counter_path.read_text(
                encoding="utf-8").strip().split()[0]))
        except (OSError, ValueError, IndexError):
            return None

    def load_counter(self):
        """Load counter.txt into memory if present (no write, no count)."""
        with self._counter_lock:
            if self._counter is None:
                value = self.read_counter_file()
                if value is not None:
                    self._counter = value
                    self.counter_source = "file"
            return self._counter

    def ensure_counter(self):
        """Resume from counter.txt; seed once by counting files if absent."""
        with self._counter_lock:
            if self._counter is not None:
                return self._counter
            value = self.read_counter_file()
            if value is not None:
                self._counter, self.counter_source = value, "file"
            else:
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
            with open(tmp, "w", encoding="utf-8", newline="\n") as f:
                f.write(f"{self._counter}\n")
                if self.fsync:
                    f.flush()
                    os.fsync(f.fileno())
            os.replace(tmp, self.counter_path)   # atomic for live readers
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
            self._flush_counter_locked()        # throttled, still live
            return self._counter

    def set_counter(self, value):
        """Authoritative recount: overwrite counter.txt with value."""
        with self._counter_lock:
            self._counter = max(0, int(value))
            self.counter_source = "counted"
            self._counter_dirty = True
            self._flush_counter_locked(force=True)
            return self._counter

    def post_path(self, category_id, topic_id, post_id):
        return (self.root / str(int(category_id)) / str(int(topic_id))
                / f"{int(post_id)}.jsonl")

    def topic_dir(self, category_id, topic_id):
        return self.root / str(int(category_id)) / str(int(topic_id))

    def existing_ids(self, category_id, topic_id):
        d = self.topic_dir(category_id, topic_id)
        try:
            return {int(p.stem) for p in d.iterdir()
                    if p.suffix == ".jsonl" and p.stem.isdigit()}
        except (FileNotFoundError, NotADirectoryError):
            return set()

    def existing_count(self, category_id, topic_id):
        return len(self.existing_ids(category_id, topic_id))

    def write_post(self, post):
        """Atomically write one post file. False if it already existed."""
        path = self.post_path(post["category_id"], post["topic_id"], post["id"])
        if path.exists():
            return False
        self.ensure_counter()   # seed from disk before this file exists
        with self._lock:
            if path.parent not in self._dirs:
                path.parent.mkdir(parents=True, exist_ok=True)
                self._dirs.add(path.parent)
        tmp = path.with_name(f".{path.name}.{os.getpid()}."
                             f"{threading.get_ident()}.tmp")
        line = json.dumps(post, ensure_ascii=False, separators=(",", ":")) + "\n"
        try:
            with open(tmp, "w", encoding="utf-8", newline="\n") as f:
                f.write(line)
                if self.fsync:
                    f.flush()
                    os.fsync(f.fileno())
            try:
                os.link(tmp, path)      # never overwrite an existing post
            except FileExistsError:
                return False
            except OSError:
                if path.exists():
                    return False
                os.replace(tmp, path)
                self.increment_counter()
                return True
            self.increment_counter()
            return True
        finally:
            try:
                tmp.unlink()
            except OSError:
                pass

    def count_all(self):
        """Count every post file. Slow with millions of files: opt-in only."""
        total = topics = categories = 0
        if not self.root.exists():
            return {"posts": 0, "topics": 0, "categories": 0}
        for cat in self.root.iterdir():
            if not cat.is_dir() or not cat.name.isdigit():
                continue
            categories += 1
            for topic in cat.iterdir():
                if not topic.is_dir() or not topic.name.isdigit():
                    continue
                topics += 1
                total += sum(1 for p in topic.iterdir()
                             if p.suffix == ".jsonl" and p.stem.isdigit())
        return {"posts": total, "topics": topics, "categories": categories}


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
        return c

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
                "fsync": self.fsync, "proxy_count": len(self.proxies)}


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
        self.store = FileStore(self.config.db_root, self.config.fsync)
        self.limiter = RateLimiter(self.config.rps)
        self._fetcher = fetcher
        self._http = KeepAliveFetcher(self.config.timeout)
        self._stop = threading.Event()
        self._thread = None
        self._lock = threading.Lock()
        self._proxy_i = 0
        self._proxy_bad_until = {}
        self._reset_stats()
        self.logs = deque(maxlen=200)
        self.errors = deque(maxlen=50)
        self.categories = []
        self._blocked_until = 0.0
        self._block_streak = 0
        self._jobs = None
        self.disk_count = None
        self.store.load_counter()   # show resumed total in UI pre-start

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
            counter = FileStore(self.config.db_root).read_counter_file()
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
            "layout": "<db-root>/<category>/<topic>/<post>.jsonl",
            "http": self._http.stats(),
        })
        return s

    # -- fetching ---------------------------------------------------------
    def _next_proxy(self):
        proxies = self.config.proxies
        if not proxies:
            return None
        now = time.monotonic()
        for _ in range(len(proxies)):
            with self._lock:
                proxy = proxies[self._proxy_i % len(proxies)]
                self._proxy_i += 1
            if self._proxy_bad_until.get(proxy, 0) <= now:
                return proxy
        return None

    def _fetch_once(self, url):
        if self._fetcher:
            return self._fetcher(url)
        proxy = self._next_proxy()
        if not proxy:
            self._http.timeout = self.config.timeout
            return self._http.get(url)   # keepalive + gzip pipeline
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({"http": proxy, "https": proxy}))
        req = urllib.request.Request(url, headers={
            "User-Agent": USER_AGENT, "Accept-Encoding": "gzip",
            "Accept": "text/html,application/xhtml+xml"})
        try:
            with opener.open(req, timeout=self.config.timeout) as r:
                raw = r.read()
                if (r.headers.get("Content-Encoding") or "").lower() == "gzip":
                    raw = gzip.decompress(raw)
                return raw.decode("utf-8", "replace")
        except Exception:
            self._proxy_bad_until[proxy] = time.monotonic() + 300
            raise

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
        """Rate-limited fetch with adaptive backoff. None on give-up."""
        delay = 1.0
        attempt = blocks = 0
        while attempt < max(1, self.config.retries) and blocks <= 20:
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
                result = self._fetch_once(url)
                with self._lock:
                    self._block_streak = 0
                return result
            except urllib.error.HTTPError as e:
                if e.code == 404:
                    return None
                if e.code in (401, 403, 429, 521):
                    blocks += 1
                    wait = self._note_block(e.code, url)
                    if attempt >= max(1, self.config.retries):
                        return None     # cooldown pauses later fetches
                    if self._stop.wait(min(wait, 5)):
                        return None
                    continue
                self._err(f"HTTP {e.code} {url} (retry in {delay:.0f}s)")
                if self._stop.wait(delay):
                    return None
                delay = min(delay * 2, 30)
            except Exception as e:  # network, timeout, proxy, decode
                self._err(f"{type(e).__name__}: {e} {url}")
                if self._stop.wait(delay):
                    return None
                delay = min(delay * 2, 30)
        return None

    # -- work -------------------------------------------------------------
    def _scrape_topic(self, topic):
        cid, tid = topic["category_id"], topic["id"]
        expected = int(topic.get("replies") or 0) + 1
        existing = self.store.existing_ids(cid, tid)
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
                try:
                    if self.store.write_post(post):
                        existing.add(post["id"])
                        self._bump("posts_written")
                        with self._lock:
                            self._write_times.append(time.monotonic())
                            self.stats["bytes_written"] += len(
                                json.dumps(post, ensure_ascii=False))
                    else:
                        self._bump("posts_skipped_existing")
                except OSError as e:
                    self._err(f"write failed {cid}/{tid}/{post['id']}: {e}")
        self._bump("topics_done")

    def _run(self):
        cfg = self.config
        self.store = FileStore(cfg.db_root, cfg.fsync)
        with self._lock:
            self.stats.update(running=True, phase="categories",
                              started_at=datetime.now().isoformat(),
                              finished_at="")
        try:
            self.store.root.mkdir(parents=True, exist_ok=True)
            total = self.store.ensure_counter()
            self.log(f"db root {self.store.root} "
                     f"layout <category>/<topic>/<post>.jsonl")
            self.log(f"counter.txt total {total:,} "
                     f"(resumed from {self.store.counter_source})")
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
            self.log("stopped" if self._stop.is_set() else "finished")
        except Exception as e:
            self._err(f"fatal {type(e).__name__}: {e}")
        finally:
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
        return True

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
            if not self.stats["running"]:
                self.store = FileStore(cfg.db_root, cfg.fsync)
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
        return cfg.public()

    def count_disk(self):
        self.disk_count = FileStore(self.config.db_root).count_all()
        if not self.stats["running"]:
            # Recount is authoritative: repair any counter.txt drift.
            self.store = FileStore(self.config.db_root, self.config.fsync)
            self.store.set_counter(self.disk_count["posts"])
        return self.disk_count


def main(argv=None):
    p = argparse.ArgumentParser(description="Scratch forum FS scraper")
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
    p.add_argument("--ui", action="store_true", help="serve the UI instead")
    p.add_argument("--port", type=int, default=8010)
    p.add_argument("--count", action="store_true",
                   help="count existing post files (slow) and exit")
    a = p.parse_args(argv)
    cfg = Config.from_env()
    cfg.db_root, cfg.rps, cfg.workers = a.db_root, a.rps, a.workers
    cfg.cpu_fraction, cfg.queue_size = a.cpu_fraction, a.queue_size
    cfg.mode, cfg.categories = a.mode, a.category
    cfg.max_topics, cfg.max_category_pages = a.max_topics, a.max_category_pages
    scraper = Scraper(cfg)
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
