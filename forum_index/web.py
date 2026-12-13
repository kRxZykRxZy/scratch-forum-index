"""Website: clean dark UI + JSON API, stdlib http.server only.

Routes:
  /                     latest feed + stats + categories
  /search?q=&author=&category=   search posts (cache first, then DB)
  /topics?q=            search topics
  /categories           browse categories
  /category/{id}        topics in a category
  /topic/{id}           indexed posts in a topic
  /stats                index statistics
  /api/latest /api/search /api/categories /api/stats   JSON
  /health               UptimeRobot ping target
  POST /admin/scrape    trigger a latest scrape (needs SCRAPE_TOKEN)
"""
from __future__ import annotations

import hashlib
import hmac
import html
import json
import secrets
import time
import mimetypes
import os
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, urlparse

from .cache import LatestPostsCache
from .config import CONFIG
from .db import Database, utcnow

CSS = """
:root{--bg:#0b0e14;--panel:#121826;--panel2:#171f31;--text:#e6ebf5;--muted:#93a1b8;
--accent:#4da3ff;--accent2:#ffb84d;--border:#232d42}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);
font:15px/1.55 -apple-system,'Segoe UI',Roboto,Helvetica,Arial,sans-serif}
a{color:var(--accent);text-decoration:none}a:hover{text-decoration:underline}
header{background:var(--panel);border-bottom:1px solid var(--border);
padding:14px 20px;display:flex;gap:18px;align-items:center;flex-wrap:wrap}
header .logo{font-size:19px;font-weight:700;color:var(--text)}
header nav a{margin-right:14px;color:var(--muted)}
main{max-width:980px;margin:0 auto;padding:20px}
.card{background:var(--panel);border:1px solid var(--border);border-radius:10px;
padding:14px 16px;margin:0 0 12px}
.meta{color:var(--muted);font-size:13px}
.title{font-weight:650;font-size:16px}
.body{white-space:pre-wrap;word-break:break-word;margin-top:6px;color:#cfd8e8}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px}
.stat{background:var(--panel);border:1px solid var(--border);border-radius:10px;padding:14px}
.stat b{font-size:24px;display:block}
input,select,button{background:var(--panel2);color:var(--text);
border:1px solid var(--border);border-radius:8px;padding:9px 12px;font-size:15px}
button{background:var(--accent);color:#06101f;font-weight:650;cursor:pointer;border:0}
form.search{display:flex;gap:8px;flex-wrap:wrap;margin:0 0 16px}
form.search input[type=search]{flex:1;min-width:220px}
.badge{display:inline-block;background:var(--panel2);border:1px solid var(--border);
border-radius:999px;padding:1px 9px;font-size:12px;color:var(--muted);margin-right:6px}
footer{color:var(--muted);text-align:center;padding:24px;font-size:13px}
mark{background:#5a4a12;color:#ffe9a8;border-radius:2px}
"""


def esc(value) -> str:
    return html.escape(str(value if value is not None else ""), quote=True)


def highlight(text: str, q: str) -> str:
    safe = esc(text)
    if q:
        safe = re.sub(re.escape(esc(q)), lambda m: f"<mark>{m.group(0)}</mark>",
                      safe, flags=re.I)
    return safe


def excerpt(text: str, limit: int = 600) -> str:
    text = (text or "").strip()
    return text if len(text) <= limit else text[:limit].rstrip() + "…"


class App:
    """Holds db + cache + optional background scraper for the handler."""

    def __init__(self, db: Database, cache: LatestPostsCache, scraper_factory=None):
        self.db = db
        self.cache = cache
        self.scraper_factory = scraper_factory
        self._scraping = threading.Lock()
        self.rps = CONFIG.scrape_rps
        self.current_scraper = None
        self.scraper_mode = ""
        self.scraper_started_at = ""
        self._login_attempts = []

    def refresh_cache(self) -> int:
        posts = self.db.latest_posts(limit=self.cache.capacity)
        return self.cache.refresh(posts, refreshed_at=utcnow())

    def trigger_scrape(self, mode: str = "latest") -> bool:
        if not self.scraper_factory or not self._scraping.acquire(blocking=False):
            return False
        self.scraper_mode = mode
        self.scraper_started_at = utcnow()
        def work():
            try:
                try:
                    scraper = self.scraper_factory(rps=self.rps)
                except TypeError:
                    scraper = self.scraper_factory()
                self.current_scraper = scraper
                if mode == "backfill":
                    scraper.run_backfill()
                elif mode == "sample":
                    scraper.run_sample()
                else:
                    scraper.run_latest()
                self.refresh_cache()
            except Exception as exc:
                print(f"background scrape failed: {exc}")
            finally:
                self.current_scraper = None
                self.scraper_mode = ""
                self._scraping.release()
        threading.Thread(target=work, daemon=True).start()
        return True

    def pause_scrape(self) -> bool:
        if self.current_scraper is not None:
            self.current_scraper.stop()
            return True
        return False

    @property
    def scraping(self) -> bool:
        return self._scraping.locked()

    # -- admin auth: password from env only, HMAC session token ----------
    def _admin_secret(self) -> bytes:
        base = CONFIG.admin_session_secret or CONFIG.admin_password
        return hashlib.sha256(("sfi-admin:" + base).encode()).digest()

    def check_admin_password(self, password: str) -> bool:
        if not CONFIG.admin_password:
            return False
        return hmac.compare_digest(
            hashlib.sha256(str(password).encode()).hexdigest(),
            hashlib.sha256(CONFIG.admin_password.encode()).hexdigest())

    def make_admin_token(self, ttl: int = 12 * 3600) -> str:
        exp = str(int(time.time()) + ttl)
        sig = hmac.new(self._admin_secret(), exp.encode(), hashlib.sha256).hexdigest()
        return f"{exp}.{sig}"

    def verify_admin_token(self, token: str) -> bool:
        if not CONFIG.admin_password or not token or "." not in token:
            return False
        exp, sig = token.rsplit(".", 1)
        try:
            if int(exp) < time.time():
                return False
        except ValueError:
            return False
        expected = hmac.new(self._admin_secret(), exp.encode(), hashlib.sha256).hexdigest()
        return hmac.compare_digest(sig, expected)

    def admin_stats(self) -> dict:
        stats = self.db.stats()
        stats.update({
            "cached_posts": len(self.cache),
            "cache_capacity": self.cache.capacity,
            "cache_approx_bytes": self.cache.approx_bytes(),
            "cache_refreshed_at": self.cache.refreshed_at,
            "rps": self.rps,
            "scrape_workers": getattr(CONFIG, "scrape_workers", 8),
            "write_concurrency": getattr(
                self.db, "effective_write_concurrency",
                getattr(CONFIG, "write_concurrency", 4)),
            "write_queue_depth": (
                self.current_scraper.write_queue_depth
                if self.current_scraper is not None else 0),
            "scraping": self.scraping,
            "scraper_mode": self.scraper_mode,
            "scraper_started_at": self.scraper_started_at,
            "scrape_interval_minutes": CONFIG.scrape_interval_minutes,
            "admin_enabled": bool(CONFIG.admin_password),
        })
        try:
            stats["recent_runs"] = self.db.query(
                "SELECT * FROM scrape_runs ORDER BY id DESC LIMIT 10")
            stats["state"] = {r["key"]: r["value"] for r in self.db.query(
                "SELECT key, value FROM scrape_state WHERE key NOT LIKE 'topic_page:%' LIMIT 50")}
        except Exception:
            stats["recent_runs"] = []
        return stats


def layout(title: str, content: str) -> bytes:
    page = f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{esc(title)} · Scratch Forum Index</title><style>{CSS}</style></head>
<body><header><a class="logo" href="/">Scratch Forum Index</a>
<nav><a href="/">Latest</a><a href="/categories">Categories</a>
<a href="/topics">Topics</a><a href="/stats">Stats</a></nav></header>
<main>{content}</main>
<footer>Unofficial index of public Scratch forum posts ·
<a href="https://scratch.mit.edu/discuss/">scratch.mit.edu/discuss</a></footer>
</body></html>"""
    return page.encode()


def post_card(post: dict, q: str = "") -> str:
    topic_id = post.get("topic_id") or 0
    title = post.get("topic_title") or f"Topic {topic_id}"
    return f"""<article class="card">
<div class="meta"><span class="badge">{esc(post.get('category_name') or 'Forum')}</span>
<a href="/topic/{topic_id}">{esc(title)}</a></div>
<div class="meta">by <a href="/search?author={quote(str(post.get('author') or ''))}">{esc(post.get('author'))}</a>
· {esc(post.get('created_at'))} ·
<a href="https://scratch.mit.edu/discuss/post/{post.get('id')}/">original post ↗</a></div>
<div class="body">{highlight(excerpt(post.get('body_text') or ''), q)}</div>
</article>"""


def search_form(q: str = "", author: str = "", categories=None, category_id: int = 0) -> str:
    options = '<option value="0">All categories</option>'
    for cat in categories or []:
        selected = " selected" if int(cat["id"]) == category_id else ""
        options += f'<option value="{cat["id"]}"{selected}>{esc(cat["name"])}</option>'
    return f"""<form class="search" action="/search" method="get">
<input type="search" name="q" value="{esc(q)}" placeholder="Search posts and topic titles…">
<input type="text" name="author" value="{esc(author)}" placeholder="Author (exact)">
<select name="category">{options}</select>
<button type="submit">Search</button></form>"""


def make_handler(app: App):
    class Handler(BaseHTTPRequestHandler):
        server_version = "ScratchForumIndex/1.0"

        def log_message(self, fmt, *args):  # keep logs quiet
            pass

        # -- helpers -----------------------------------------------------
        def send_bytes(self, body: bytes, content_type="text/html; charset=utf-8",
                       status=200):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(body)

        def send_json(self, payload, status=200):
            self.send_bytes(json.dumps(payload).encode(),
                            "application/json", status)

        def param(self, query: dict, name: str, default: str = "") -> str:
            values = query.get(name) or [default]
            return values[0].strip()

        def is_admin(self) -> bool:
            auth = self.headers.get("Authorization", "")
            token = auth[7:] if auth.startswith("Bearer ") else self.headers.get("X-Admin-Token", "")
            return app.verify_admin_token(token.strip())

        def read_json(self) -> dict:
            try:
                length = int(self.headers.get("Content-Length") or 0)
                if length <= 0 or length > 65536:
                    return {}
                return json.loads(self.rfile.read(length).decode() or "{}")
            except Exception:
                return {}

        def int_param(self, query: dict, name: str, default: int) -> int:
            try:
                return int(self.param(query, name, str(default)))
            except ValueError:
                return default

        # -- routes --------------------------------------------------------
        def do_GET(self):
            parsed = urlparse(self.path)
            path, query = parsed.path.rstrip("/") or "/", parse_qs(parsed.query)
            try:
                if path == "/health":
                    return self.send_json({"ok": True, "cached_posts": len(app.cache),
                                           "backend": app.db.backend})
                if path == "/api/admin/stats":
                    if not self.is_admin():
                        return self.send_json({"error": "unauthorised"}, status=401)
                    return self.send_json(app.admin_stats())
                if path == "/api/stats":
                    stats = app.db.stats()
                    stats["cached_posts"] = len(app.cache)
                    stats["cache_capacity"] = app.cache.capacity
                    stats["cache_approx_bytes"] = app.cache.approx_bytes()
                    return self.send_json(stats)
                if path == "/api/categories":
                    return self.send_json({"categories": app.db.categories()})
                if path == "/api/latest":
                    limit = min(200, max(1, self.int_param(query, "limit", 50)))
                    offset = max(0, self.int_param(query, "offset", 0))
                    posts = (app.cache.latest(limit) if offset == 0 else []) or \
                        app.db.latest_posts(limit, offset)
                    return self.send_json({"posts": posts, "source": "cache" if offset == 0 else "db"})
                if path == "/api/search":
                    q = self.param(query, "q")
                    author = self.param(query, "author")
                    category_id = self.int_param(query, "category", 0)
                    limit = min(200, max(1, self.int_param(query, "limit", 50)))
                    offset = max(0, self.int_param(query, "offset", 0))
                    cached = app.cache.search(q, author, category_id, limit) if offset == 0 else []
                    posts = cached if len(cached) >= limit else \
                        app.db.search_posts(q, author, category_id, limit, offset)
                    topics = app.db.search_topics(q, 20) if q and offset == 0 else []
                    return self.send_json({"posts": posts, "topics": topics, "query": q})
                if path == "/api/topics":
                    q = self.param(query, "q")
                    limit = min(200, max(1, self.int_param(query, "limit", 50)))
                    offset = max(0, self.int_param(query, "offset", 0))
                    return self.send_json({"topics": app.db.search_topics(q, limit, offset), "query": q})
                m = re.fullmatch(r"/api/topic/(\d+)", path)
                if m:
                    tid = int(m.group(1))
                    topic = app.db.topic(tid)
                    limit = min(200, max(1, self.int_param(query, "limit", 100)))
                    offset = max(0, self.int_param(query, "offset", 0))
                    posts = app.db.posts_in_topic(tid, limit, offset)
                    if not topic and not posts:
                        return self.send_json({"error": "topic not indexed", "id": tid,
                            "scratch_url": f"https://scratch.mit.edu/discuss/topic/{tid}/"}, status=404)
                    return self.send_json({"topic": topic, "posts": posts,
                        "total_posts": app.db.count_posts_in_topic(tid)})
                m = re.fullmatch(r"/api/post/(\d+)", path)
                if m:
                    pid = int(m.group(1)); post = app.db.post(pid)
                    if not post:
                        return self.send_json({"error": "post not indexed", "id": pid,
                            "scratch_url": f"https://scratch.mit.edu/discuss/post/{pid}/"}, status=404)
                    return self.send_json({"post": post})
                m = re.fullmatch(r"/api/category/(\d+)", path)
                if m:
                    cid = int(m.group(1)); cat = app.db.category(cid)
                    if not cat:
                        return self.send_json({"error": "category not indexed", "id": cid,
                            "scratch_url": f"https://scratch.mit.edu/discuss/{cid}/"}, status=404)
                    limit = min(200, max(1, self.int_param(query, "limit", 50)))
                    offset = max(0, self.int_param(query, "offset", 0))
                    return self.send_json({"category": cat,
                        "topics": app.db.topics_in_category(cid, limit, offset),
                        "total_topics": app.db.count_topics_in_category(cid)})
                if path.startswith("/assets/") or path in ("/favicon.svg",):
                    if self.serve_frontend(path):
                        return
                    return self.send_json({"error": "not found"}, status=404)
                if path == "/classic":
                    return self.home()
                if path == "/":
                    if self.serve_frontend(path):
                        return
                    return self.home()
                if path in ("/search", "/topics", "/categories", "/stats", "/admin") or \
                        re.fullmatch(r"/(category|topic|post)/\d+", path):
                    if self.serve_frontend(path):
                        return
                if path == "/search":
                    return self.search(query)
                if path == "/topics":
                    return self.topics(query)
                if path == "/categories":
                    return self.categories_page()
                if path == "/stats":
                    return self.stats_page()
                m = re.fullmatch(r"/category/(\d+)", path)
                if m:
                    return self.category_page(int(m.group(1)), query)
                m = re.fullmatch(r"/topic/(\d+)", path)
                if m:
                    return self.topic_page(int(m.group(1)), query)
                m = re.fullmatch(r"/post/(\d+)", path)
                if m:
                    self.send_response(302)
                    self.send_header(
                        "Location",
                        f"https://scratch.mit.edu/discuss/post/{m.group(1)}/")
                    self.end_headers()
                    return
                if not path.startswith("/api/") and self.serve_frontend(path):
                    return
                return self.send_bytes(layout("Not found", "<h1>Not found</h1>"),
                                       status=404)
            except BrokenPipeError:
                pass
            except Exception as exc:
                return self.send_json({"error": str(exc)}, status=500)

        def do_OPTIONS(self):
            self.send_response(204)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type, X-Scrape-Token, Authorization, X-Admin-Token")
            self.end_headers()

        def serve_frontend(self, path):
            dist = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                "frontend", "dist")
            index = os.path.join(dist, "index.html")
            if not os.path.isfile(index):
                return False
            rel = path.lstrip("/")
            candidate = os.path.normpath(os.path.join(dist, rel)) if rel else index
            if rel and candidate.startswith(dist) and os.path.isfile(candidate):
                ctype = mimetypes.guess_type(candidate)[0] or "application/octet-stream"
                with open(candidate, "rb") as fh:
                    self.send_bytes(fh.read(), ctype)
                return True
            if "." in os.path.basename(path):  # missing asset
                return False
            with open(index, "rb") as fh:
                self.send_bytes(fh.read())
            return True

        def do_POST(self):
            parsed = urlparse(self.path)
            path = parsed.path.rstrip("/")
            if path == "/api/admin/login":
                now = time.time()
                app._login_attempts = [t for t in app._login_attempts if now - t < 300]
                if len(app._login_attempts) >= 10:
                    return self.send_json({"error": "too many attempts, wait 5 minutes"}, status=429)
                body = self.read_json()
                if not CONFIG.admin_password:
                    return self.send_json({"error": "admin disabled: set ADMIN_PASSWORD env var"}, status=503)
                if not app.check_admin_password(str(body.get("password", ""))):
                    app._login_attempts.append(now)
                    return self.send_json({"error": "wrong password"}, status=401)
                return self.send_json({"token": app.make_admin_token(), "expires_in": 12 * 3600})
            if path.startswith("/api/admin/"):
                if not self.is_admin():
                    return self.send_json({"error": "unauthorised"}, status=401)
                body = self.read_json()
                if path == "/api/admin/config":
                    try:
                        rps = float(body.get("rps"))
                    except (TypeError, ValueError):
                        return self.send_json({"error": "rps must be a number"}, status=400)
                    app.rps = max(0.2, min(rps, 10.0))
                    if app.current_scraper is not None:
                        # Shared limiter: total rate across all workers.
                        app.current_scraper.fetcher.limiter.set_rps(app.rps)
                    return self.send_json({"rps": app.rps})
                if path == "/api/admin/scraper":
                    action = str(body.get("action", ""))
                    if action in ("start_latest", "start_backfill", "start_sample"):
                        started = app.trigger_scrape(action.replace("start_", ""))
                        return self.send_json({"started": started, "mode": app.scraper_mode},
                                              status=202 if started else 409)
                    if action == "pause":
                        return self.send_json({"paused": app.pause_scrape()})
                    return self.send_json({"error": "unknown action"}, status=400)
                if path == "/api/admin/cache/refresh":
                    return self.send_json({"cached_posts": app.refresh_cache()})
                return self.send_json({"error": "not found"}, status=404)
            if path == "/admin/scrape":
                token = self.headers.get("X-Scrape-Token", "")
                if not CONFIG.scrape_token or token != CONFIG.scrape_token:
                    return self.send_json({"error": "unauthorised"}, status=401)
                started = app.trigger_scrape()
                return self.send_json({"started": started},
                                      status=202 if started else 409)
            return self.send_json({"error": "not found"}, status=404)

        # -- pages ---------------------------------------------------------
        def home(self):
            stats = app.db.stats()
            posts = app.cache.latest(30) or app.db.latest_posts(30)
            cards = "".join(post_card(p) for p in posts) or \
                '<div class="card">No posts indexed yet. Run the scraper: ' \
                '<code>python3 scraper.py sample</code></div>'
            content = f"""<h1>Latest forum posts</h1>
{search_form(categories=app.db.categories())}
<div class="grid">
<div class="stat"><b>{stats['posts']:,}</b>posts indexed</div>
<div class="stat"><b>{stats['topics']:,}</b>topics</div>
<div class="stat"><b>{stats['categories']:,}</b>categories</div>
<div class="stat"><b>{len(app.cache):,}</b>in latest-posts cache</div>
</div><p></p>{cards}"""
            self.send_bytes(layout("Latest", content))

        def search(self, query):
            q = self.param(query, "q")
            author = self.param(query, "author")
            category_id = self.int_param(query, "category", 0)
            cached = app.cache.search(q, author, category_id, 50)
            posts = cached if len(cached) >= 50 else \
                app.db.search_posts(q, author, category_id, 50)
            topics = app.db.search_topics(q, 20) if q else []
            topic_cards = "".join(
                f'<div class="card"><span class="badge">{esc(t.get("category_name"))}</span>'
                f'<a class="title" href="/topic/{t["id"]}">{highlight(t.get("title") or "", q)}</a>'
                f'<div class="meta">by {esc(t.get("author"))} · {t.get("replies", 0)} replies · '
                f'last post {esc(t.get("last_post_at"))}</div></div>'
                for t in topics)
            cards = "".join(post_card(p, q) for p in posts) or \
                '<div class="card">No matching posts in the index yet.</div>'
            content = f"""<h1>Search</h1>
{search_form(q, author, app.db.categories(), category_id)}
{'<h2>Topics</h2>' + topic_cards if topic_cards else ''}
<h2>Posts</h2>{cards}"""
            self.send_bytes(layout("Search", content))

        def topics(self, query):
            q = self.param(query, "q")
            rows = app.db.search_topics(q, 100)
            cards = "".join(
                f'<div class="card"><span class="badge">{esc(t.get("category_name"))}</span>'
                f'<a class="title" href="/topic/{t["id"]}">{highlight(t.get("title") or "", q)}</a>'
                f'<div class="meta">by {esc(t.get("author"))} · {t.get("replies", 0)} replies · '
                f'{t.get("views", 0)} views · last post {esc(t.get("last_post_at"))} '
                f'by {esc(t.get("last_post_by"))}</div></div>'
                for t in rows) or '<div class="card">No topics indexed yet.</div>'
            content = f"""<h1>Topics</h1>
<form class="search" action="/topics" method="get">
<input type="search" name="q" value="{esc(q)}" placeholder="Search topic titles or authors…">
<button type="submit">Search</button></form>{cards}"""
            self.send_bytes(layout("Topics", content))

        def categories_page(self):
            rows = app.db.categories()
            groups: dict[str, list] = {}
            for cat in rows:
                groups.setdefault(cat.get("group_name") or "Forums", []).append(cat)
            sections = ""
            for group, cats in groups.items():
                cards = "".join(
                    f'<div class="card"><a class="title" href="/category/{c["id"]}">'
                    f'{esc(c["name"])}</a><div class="meta">{esc(c.get("description"))}</div>'
                    f'<div class="meta">{int(c.get("topic_count") or 0):,} topics · '
                    f'{int(c.get("post_count") or 0):,} posts on Scratch · '
                    f'last post {esc(c.get("last_post_at"))}</div></div>'
                    for c in cats)
                sections += f"<h2>{esc(group)}</h2>{cards}"
            self.send_bytes(layout(
                "Categories",
                f"<h1>Categories</h1>{sections or '<div class=card>No categories yet.</div>'}"))

        def category_page(self, category_id: int, query):
            cat = app.db.category(category_id)
            if not cat:
                return self.send_bytes(layout("Not found", "<h1>Category not indexed</h1>"),
                                       status=404)
            page = max(1, self.int_param(query, "page", 1))
            topics = app.db.topics_in_category(category_id, 50, (page - 1) * 50)
            cards = "".join(
                f'<div class="card">{"<span class=badge>Sticky</span>" if t.get("sticky") else ""}'
                f'<a class="title" href="/topic/{t["id"]}">{esc(t.get("title"))}</a>'
                f'<div class="meta">by {esc(t.get("author"))} · {t.get("replies", 0)} replies · '
                f'last post {esc(t.get("last_post_at"))} by {esc(t.get("last_post_by"))}</div></div>'
                for t in topics) or '<div class="card">No topics indexed in this category yet.</div>'
            pager = ""
            if page > 1:
                pager += f'<a href="/category/{category_id}?page={page - 1}">← Newer</a> '
            if len(topics) == 50:
                pager += f'<a href="/category/{category_id}?page={page + 1}">Older →</a>'
            content = f"""<h1>{esc(cat['name'])}</h1>
<p class="meta">{esc(cat.get('description'))} ·
<a href="https://scratch.mit.edu/discuss/{category_id}/">open on Scratch ↗</a></p>
{cards}<p>{pager}</p>"""
            self.send_bytes(layout(cat["name"], content))

        def topic_page(self, topic_id: int, query):
            topic = app.db.topic(topic_id)
            page = max(1, self.int_param(query, "page", 1))
            posts = app.db.posts_in_topic(topic_id, 100, (page - 1) * 100)
            title = (topic or {}).get("title") or f"Topic {topic_id}"
            cards = "".join(
                f'<article class="card"><div class="meta">#{p.get("position") or "?"} '
                f'by <a href="/search?author={quote(str(p.get("author") or ""))}">{esc(p.get("author"))}</a>'
                f' · {esc(p.get("created_at"))} · '
                f'<a href="https://scratch.mit.edu/discuss/post/{p["id"]}/">original ↗</a></div>'
                f'<div class="body">{esc(p.get("body_text"))}</div></article>'
                for p in posts) or \
                '<div class="card">No posts from this topic indexed yet.</div>'
            pager = ""
            if page > 1:
                pager += f'<a href="/topic/{topic_id}?page={page - 1}">← Previous</a> '
            if len(posts) == 100:
                pager += f'<a href="/topic/{topic_id}?page={page + 1}">Next →</a>'
            content = f"""<h1>{esc(title)}</h1>
<p class="meta">{esc((topic or {}).get('category_name') or '')} ·
<a href="https://scratch.mit.edu/discuss/topic/{topic_id}/">open on Scratch ↗</a></p>
{cards}<p>{pager}</p>"""
            self.send_bytes(layout(title, content))

        def stats_page(self):
            stats = app.db.stats()
            last = stats.get("last_run") or {}
            content = f"""<h1>Index stats</h1><div class="grid">
<div class="stat"><b>{stats['posts']:,}</b>posts indexed</div>
<div class="stat"><b>{stats['topics']:,}</b>topics</div>
<div class="stat"><b>{stats['categories']:,}</b>categories</div>
<div class="stat"><b>{stats['authors']:,}</b>authors seen</div>
<div class="stat"><b>{len(app.cache):,}</b>posts in cache (max {app.cache.capacity:,})</div>
<div class="stat"><b>{app.cache.approx_bytes() / 1_000_000:.1f} MB</b>approx. cache size</div>
</div>
<div class="card"><div class="meta">Database backend</div>{esc(stats['backend'])}
<div class="meta">Newest indexed post</div>{esc(stats['newest_post_at'] or '—')}
<div class="meta">Oldest indexed post</div>{esc(stats['oldest_post_at'] or '—')}
<div class="meta">Last scrape run</div>
{esc(last.get('mode') or 'never')} · finished {esc(last.get('finished_at') or '—')} ·
{last.get('pages', 0)} pages · {last.get('posts', 0)} posts · {last.get('errors', 0)} errors
<div class="meta">Cache refreshed</div>{esc(app.cache.refreshed_at or '—')}</div>"""
            self.send_bytes(layout("Stats", content))

    return Handler


def serve(app: App, host: str, port: int) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer((host, port), make_handler(app))
    server.daemon_threads = True
    return server
