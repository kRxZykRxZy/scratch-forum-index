import json, sys, tempfile, threading, unittest, urllib.request
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scraper import (Config, FileStore, SqliteStore, Scraper, parse_categories,
                     parse_posts, parse_topic_list)
from scraper_ui import make_handler
from http.server import ThreadingHTTPServer

CATS = """<table><tr><td><a href="/discuss/7/">Show and Tell</a></td>
<td>10</td><td>200</td><td>Today 01:02:03 by bob</td></tr></table>"""
TOPICS = """<table><tr class="sticky"><td><a href="/discuss/topic/42/">Hi</a>
 by <a href="/users/alice/">alice</a></td><td>1</td><td>99</td>
<td>Today 01:02:03 by bob</td></tr></table>
<a href="?page=3">3</a>"""
POSTS = """<div id="p100"><a href="/discuss/post/100/">Dec. 7, 2026 11:11:37</a>
<span class="username">alice</span><div class="postmsg"><p>Hello <b>world</b></p>
<div class="postsignature">sig</div></div> #1</div>
<div id="p101"><a href="/discuss/post/101/">Today 10:00:00</a>
<a href="/users/bob/">bob</a><div class="postmsg">Second</div> #2</div>"""

class ParserTests(unittest.TestCase):
    def test_categories(self):
        c = parse_categories(CATS)
        self.assertEqual([(x["id"], x["post_count"]) for x in c], [(7, 200)])
    def test_topics(self):
        t = parse_topic_list(TOPICS, 7)[0]
        self.assertEqual((t["id"], t["author"], t["replies"]), (42, "alice", 1))
    def test_posts(self):
        p = parse_posts(POSTS, 42, 7)
        self.assertEqual([x["id"] for x in p], [100, 101])
        self.assertEqual(p[0]["author"], "alice")
        self.assertIn("Hello world", p[0]["body_text"])
        self.assertNotIn("sig", p[0]["body_text"])
        self.assertEqual(p[0]["created_at"], "2026-12-07 11:11:37")

class StoreTests(unittest.TestCase):
    def test_layout_resume_no_overwrite(self):
        with tempfile.TemporaryDirectory() as d:
            s = FileStore(d)
            post = {"id": 100, "topic_id": 42, "category_id": 7,
                    "body_text": "x", "body_bbcode": "[b]x[/b]",
                    "author": "alice"}
            self.assertTrue(s.write_post(post))
            self.assertTrue((Path(d) / "7.db").exists())
            self.assertEqual(s.get_post(7, 100)["body_bbcode"], "[b]x[/b]")
            self.assertFalse(s.write_post({**post, "body_text": "changed"}))
            self.assertEqual(s.get_post(7, 100)["body_text"], "x")
            self.assertEqual(s.existing_ids(7, 42), {100})
            c = s.count_all()
            self.assertEqual((c["posts"], c["topics"], c["categories"]), (1, 1, 1))
            self.assertEqual([x["id"] for x in s.search(7, "x")], [100])
    def test_counter_live_resume_and_seed(self):
        with tempfile.TemporaryDirectory() as d:
            s = FileStore(d)
            post = {"id": 100, "topic_id": 42, "category_id": 7}
            self.assertTrue(s.write_post(post))
            self.assertEqual(s.counter_value(), 1)      # live in memory
            s.flush_counter()
            self.assertEqual((Path(d)/"counter.txt").read_text().strip(), "1")
            self.assertFalse(s.write_post(post))        # duplicate: no bump
            s.flush_counter()
            self.assertEqual((Path(d)/"counter.txt").read_text().strip(), "1")
            # Resume: new store reads counter.txt, next post -> 2.
            s2 = FileStore(d)
            self.assertEqual(s2.load_counter(), 1)
            self.assertTrue(s2.write_post({**post, "id": 101}))
            s2.flush_counter()
            self.assertEqual((Path(d)/"counter.txt").read_text().strip(), "2")
            # Missing counter: seeded once from DBs, then bumped.
            (Path(d)/"counter.txt").unlink()
            s3 = FileStore(d)
            self.assertTrue(s3.write_post({**post, "id": 102}))
            s3.flush_counter()
            self.assertEqual((Path(d)/"counter.txt").read_text().strip(), "3")
            self.assertEqual(s3.counter_source, "counted")

def fake_fetch(url):
    if url.endswith("/discuss/"): return CATS
    if "/discuss/7/" in url: return TOPICS
    if "/discuss/topic/42/" in url: return POSTS
    raise AssertionError(url)

class RunTests(unittest.TestCase):
    def test_run_then_resume_skips_complete_topic(self):
        with tempfile.TemporaryDirectory() as d:
            cfg = Config(db_root=d, rps=1000, workers=2)
            s = Scraper(cfg, fetcher=fake_fetch)
            s.start(); s._thread.join(10)
            self.assertEqual(s.stats["posts_written"], 2)
            self.assertTrue((Path(d)/"7.db").exists())
            self.assertEqual((Path(d)/"counter.txt").read_text().strip(), "2")
            self.assertEqual(s.snapshot()["counter_total"], 2)
            # Second run: DB has replies+1 posts -> no topic fetch.
            calls = []
            def fetch2(url):
                calls.append(url); return fake_fetch(url)
            s2 = Scraper(cfg, fetcher=fetch2)
            s2.start(); s2._thread.join(10)
            self.assertEqual(s2.stats["posts_written"], 0)
            self.assertEqual(s2.stats["topics_skipped_complete"], 1)
            self.assertFalse(any("/topic/" in u for u in calls))
            # Counter resumed from counter.txt, not recounted/reset.
            self.assertEqual(s2.snapshot()["counter_total"], 2)
            self.assertEqual((Path(d)/"counter.txt").read_text().strip(), "2")
    def test_live_rps_config(self):
        s = Scraper(Config(db_root="db"))
        s.update_config({"rps": 42, "categories": "5, 7"})
        self.assertEqual(s.limiter.rps, 42)
        self.assertEqual(s.config.categories, [5, 7])
        self.assertNotIn("proxies", s.config.public())

class UiTests(unittest.TestCase):
    def test_ui_api(self):
        s = Scraper(Config(db_root="db"))
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(s))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            base = f"http://127.0.0.1:{server.server_address[1]}"
            page = urllib.request.urlopen(base + "/").read().decode()
            self.assertIn("Scratch Forum Scraper", page)
            self.assertIn("chart", page)
            self.assertIn("counter.txt", page)
            self.assertIn("Total posts", page)
            api = json.loads(urllib.request.urlopen(base + "/api").read())
            self.assertIn("posts_per_second", api)
            self.assertIn("counter_total", api)
            self.assertTrue(api["counter_path"].endswith("counter.txt"))
            req = urllib.request.Request(base + "/api/config",
                data=json.dumps({"rps": 25}).encode(),
                headers={"Content-Type": "application/json"})
            out = json.loads(urllib.request.urlopen(req).read())
            self.assertEqual(out["config"]["rps"], 25)
        finally:
            server.shutdown()

if __name__ == "__main__":
    unittest.main()

class BbcodeKeepaliveTests(unittest.TestCase):
    def test_bbcode_preserved(self):
        html = ('<div id="p1"><a href="/discuss/post/1/">Today 10:00:00</a>'
                '<span class="username">a</span><div class="postmsg">'
                '<p>Hi <b>bold</b></p><blockquote><p><cite>bob wrote:</cite>'
                'q</p></blockquote></div> #1</div>')
        post = parse_posts(html, 2, 7)[0]
        self.assertIn("[b]bold[/b]", post["body_bbcode"])
        self.assertIn("[quote=bob]q[/quote]", post["body_bbcode"])
    def test_keepalive_reuses_connection(self):
        import gzip as gz
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        from scraper import KeepAliveFetcher
        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            def log_message(self, *a): pass
            def do_GET(self):
                body = gz.compress(b"hello")
                self.send_response(200)
                self.send_header("Content-Encoding", "gzip")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers(); self.wfile.write(body)
        server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            url = f"http://127.0.0.1:{server.server_address[1]}/x"
            f = KeepAliveFetcher()
            self.assertEqual(f.get(url), "hello")
            self.assertEqual(f.get(url), "hello")
            self.assertEqual(f.stats()["connections_opened"], 1)
            self.assertEqual(f.stats()["requests_reused_connection"], 1)
        finally:
            server.shutdown()

class PipelineTests(unittest.TestCase):
    def test_cpu_default_and_queue(self):
        c = Config()
        self.assertEqual(c.cpu_fraction, 0.5)
        self.assertEqual(c.queue_size, 5000)
        self.assertGreaterEqual(c.effective_workers(), 2)
        s = Scraper(Config(db_root="db"))
        s.update_config({"cpu_fraction": 0.5, "queue_size": 9999})
        self.assertEqual(s.config.queue_size, 9999)
    def test_adaptive_backoff_401(self):
        import urllib.error
        calls = {"n": 0}
        def fetcher(url):
            calls["n"] += 1
            raise urllib.error.HTTPError(url, 401, "Unauthorized", {}, None)
        s = Scraper(Config(db_root="db", rps=1000, retries=1), fetcher=fetcher)
        self.assertIsNone(s.fetch("https://scratch.mit.edu/discuss/"))
        self.assertEqual(s._block_streak, 1)
        self.assertGreater(s._blocked_until, 0)
        wait = s._note_block(521, "x")   # same window: no multiplication
        self.assertEqual(s._block_streak, 1)
        self.assertLessEqual(wait, 30)

class RamCacheTests(unittest.TestCase):
    def _post(self, pid, body="x"):
        return {"id": pid, "topic_id": 42, "category_id": 7,
                "body_text": body}
    def test_manual_flush_counter_live_no_disk_until_flush(self):
        from scraper import RamCache
        with tempfile.TemporaryDirectory() as d:
            store = FileStore(d); store.ensure_counter()
            cache = RamCache(store, cap_bytes=10**9, flush_bytes=10**9)
            self.assertTrue(cache.add(self._post(100)))
            self.assertTrue(cache.add(self._post(101)))
            self.assertFalse(cache.add(self._post(100)))   # dup in cache
            # Nothing on disk yet, but counter.txt is live.
            self.assertFalse((Path(d)/"7.db").exists())
            store.flush_counter()
            self.assertEqual((Path(d)/"counter.txt").read_text().strip(), "2")
            self.assertEqual(cache.topic_ids(7, 42), {100, 101})
            self.assertTrue(cache.flush_sync("manual"))
            self.assertTrue((Path(d)/"7.db").exists())
            self.assertEqual(cache.stats()["cache_posts"], 0)   # emptied
            self.assertEqual(cache.stats()["posts_flushed"], 2)
            store.flush_counter()
            self.assertEqual((Path(d)/"counter.txt").read_text().strip(), "2")
    def test_auto_flush_at_threshold_then_continue(self):
        from scraper import RamCache
        with tempfile.TemporaryDirectory() as d:
            store = FileStore(d); store.ensure_counter()
            # ~200B/entry with overhead: flush after ~3 posts.
            cache = RamCache(store, cap_bytes=700, flush_bytes=700)
            for pid in range(100, 110):
                self.assertTrue(cache.add(self._post(pid)))
            self.assertTrue(cache.flush_sync("manual"))
            self.assertEqual(store.count_all()["posts"], 10)
            self.assertEqual(store.counter_value(), 10)
            self.assertGreaterEqual(cache.stats()["cache_flush_count"], 2)
    def test_backpressure_cap_never_exceeded(self):
        from scraper import RamCache
        with tempfile.TemporaryDirectory() as d:
            store = FileStore(d); store.ensure_counter()
            cache = RamCache(store, cap_bytes=700, flush_bytes=700)
            peak = 0
            for pid in range(100, 130):
                cache.add(self._post(pid, "y" * 50))
                st = cache.stats()
                peak = max(peak, st["cache_bytes"] +
                           int(st["cache_flushing_mb"] * 1048576))
            cache.flush_sync("manual")
            self.assertEqual(store.count_all()["posts"], 30)
            self.assertLessEqual(peak, 700 + 400)  # one entry slack
    def test_flush_failure_kept_in_cache(self):
        from scraper import RamCache
        with tempfile.TemporaryDirectory() as d:
            store = FileStore(d); store.ensure_counter()
            cache = RamCache(store, cap_bytes=10**9, flush_bytes=10**9)
            cache.add(self._post(100))
            orig = store.write_posts
            store.write_posts = lambda *a: (_ for _ in ()).throw(OSError("disk full"))
            cache.flush_sync("manual")
            self.assertEqual(cache.stats()["cache_posts"], 1)  # not lost
            self.assertEqual(cache.stats()["cache_flush_errors"], 1)
            store.write_posts = orig
            cache.flush_sync("manual")
            self.assertEqual(cache.stats()["cache_posts"], 0)
            self.assertTrue((Path(d)/"7.db").exists())
    def test_defaults_5gb_never_flush_below(self):
        c = Config()
        self.assertEqual((c.cache_mb, c.cache_flush_mb), (5120.0, 5120.0))
        self.assertEqual(c.cache_cap_bytes, 5 * 1024**3)
        self.assertEqual(c.cache_flush_bytes, 5 * 1024**3)
        s = Scraper(Config(db_root="db"))
        s.update_config({"cache_mb": 512, "cache_flush_mb": 9999})
        self.assertEqual(s.config.cache_flush_mb, 512)  # clamped to cap
        self.assertEqual(s.cache.cap_bytes, 512 * 1048576)

class ProxyTests(unittest.TestCase):
    def test_rotation_health_masking(self):
        from scraper import ProxyPool, mask_proxy
        pool = ProxyPool(["http://user:secret@1.2.3.4:8080",
                          "http://5.6.7.8:3128"])
        self.assertEqual(pool.next(), "http://user:secret@1.2.3.4:8080")
        self.assertEqual(pool.next(), "http://5.6.7.8:3128")
        self.assertEqual(pool.next(), "http://user:secret@1.2.3.4:8080")
        pool.mark_bad("http://user:secret@1.2.3.4:8080", "HTTP 521")
        self.assertEqual(pool.next(), "http://5.6.7.8:3128")  # cooled down
        self.assertFalse(pool.has_healthy(
            exclude={"http://5.6.7.8:3128"}))
        pool.mark_ok("http://5.6.7.8:3128")
        stats = pool.stats()
        self.assertNotIn("secret", json.dumps(stats))   # masked
        self.assertEqual(stats[0]["proxy"], "http://1.2.3.4:8080")
        self.assertGreater(stats[0]["cooling_down_seconds"], 0)
        self.assertEqual(mask_proxy("http://u:p@h:9"), "http://h:9")
    def test_public_proxies_opt_in(self):
        from scraper import ProxyPool
        self.assertEqual(len(ProxyPool([], public=False)), 0)
        pool = ProxyPool([], public=True)
        self.assertEqual(len(pool), 4)
        self.assertTrue(all(x["kind"] == "public-prefix"
                            for x in pool.stats()))
    def test_cors_lol_api_key_env_header_and_masking(self):
        import os
        from unittest import mock
        from scraper import CORS_LOL_TEMPLATE, ProxyPool
        # Key alone opts cors.lol in; other public proxies stay off.
        pool = ProxyPool([], public=False, cors_lol_api_key="clol_live_test")
        self.assertEqual(len(pool), 1)
        self.assertEqual(pool.next(), CORS_LOL_TEMPLATE)
        self.assertNotIn("clol_live_test", json.dumps(pool.stats()))
        with mock.patch.dict(os.environ,
                             {"CORS_LOL_API_KEY": " clol_live_test "}):
            cfg = Config.from_env()
        self.assertEqual(cfg.cors_lol_api_key, "clol_live_test")
        self.assertTrue(cfg.public()["cors_lol_api_key_set"])
        self.assertNotIn("clol_live_test", json.dumps(cfg.public()))
        # Header sent to cors.lol only, never in the URL.
        seen = {}
        class Resp:
            headers = {}
            def read(self): return b"<html>ok</html>"
            def __enter__(self): return self
            def __exit__(self, *a): pass
        class Opener:
            def open(self, req, timeout=None):
                seen["url"] = req.full_url
                seen["key"] = req.get_header("X-api-key")
                return Resp()
        cfg = Config(db_root="db", cors_lol_api_key="clol_live_test")
        scraper = Scraper(cfg)
        with mock.patch("urllib.request.build_opener",
                        return_value=Opener()):
            html = scraper._fetch_via_proxy(
                "https://scratch.mit.edu/discuss/", CORS_LOL_TEMPLATE)
        self.assertIn("ok", html)
        self.assertEqual(seen["key"], "clol_live_test")
        self.assertNotIn("clol_live_test", seen["url"])
        # UI update: blank keeps key, null clears it, snapshot hides it.
        scraper.update_config({"cors_lol_api_key": ""})
        self.assertEqual(scraper.config.cors_lol_api_key, "clol_live_test")
        self.assertNotIn("clol_live_test",
                         json.dumps(scraper.snapshot()))
        scraper.update_config({"cors_lol_api_key": None})
        self.assertEqual(scraper.config.cors_lol_api_key, "")
        self.assertEqual(len(scraper.proxies), 0)
    def test_fetch_rotates_past_bad_proxy(self):
        # Two dead proxies + direct fallback: fetch still succeeds via
        # a local server standing in for Scratch, proxies cooled down.
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        class H(BaseHTTPRequestHandler):
            def log_message(self, *a): pass
            def do_GET(self):
                body = b"<html>ok</html>"
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers(); self.wfile.write(body)
        server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            url = f"http://127.0.0.1:{server.server_address[1]}/discuss/"
            cfg = Config(db_root="db", rps=1000, retries=4, timeout=2,
                         proxies=["http://127.0.0.1:1", "http://127.0.0.1:2"])
            s = Scraper(cfg)
            import os
            from unittest import mock
            # urllib bypasses proxies for no_proxy hosts (127.0.0.1 in CI)
            with mock.patch.dict(os.environ, {"no_proxy": "", "NO_PROXY": ""}):
                self.assertIn("ok", s.fetch(url))
            stats = s.snapshot()["proxies"]
            self.assertEqual([x["fail"] for x in stats], [1, 1])
            self.assertTrue(all(x["cooling_down_seconds"] > 0
                                for x in stats))
        finally:
            server.shutdown()
    def test_geonix_parse_fetch_health_and_toggle(self):
        import os
        from unittest import mock
        from scraper import (fetch_geonix_proxies, health_check_proxies,
                             parse_geonix_proxies)
        html = """<table>
        <tr><th>IPs</th><th>Port</th><th>Country</th><th>Type</th></tr>
        <tr><td>157.20.144.195</td><td>8089</td><td>Indonesia</td>
        <td>HTTPS</td><td>Anonymous</td></tr>
        <tr><td>46.218.29.15</td><td>80</td><td>France</td>
        <td>SOCKS5</td><td>Anonymous</td></tr>
        <tr><td>1.2.3.4</td><td>1080</td><td>Nowhere</td>
        <td>SOCKS4</td><td>Elite</td></tr></table>"""
        entries = parse_geonix_proxies(html)
        self.assertEqual([e["proxy"] for e in entries],
                         ["http://157.20.144.195:8089",
                          "socks5://46.218.29.15:80"])  # SOCKS4 skipped
        self.assertEqual(entries[1]["country"], "France")
        self.assertEqual(entries[0]["kind"], "geonix-https")
        # Auto-fetch walks type pages, dedupes, stops on repeats.
        pages = {
            "http": "<table><tr><td>10.0.0.1</td><td>8080</td>"
                    "<td>A</td><td>HTTP</td></tr></table>",
            "https": "<table><tr><td>10.0.0.2</td><td>8443</td>"
                     "<td>B</td><td>HTTPS</td></tr></table>",
            "socks5": "<table><tr><td>10.0.0.3</td><td>1080</td>"
                      "<td>C</td><td>SOCKS5</td></tr></table>",
        }
        class Resp:
            headers = {}
            def __init__(self, body): self.body = body.encode()
            def read(self): return self.body
            def __enter__(self): return self
            def __exit__(self, *a): pass
        class Opener:
            def open(self, req, timeout=None):
                for kind, body in pages.items():
                    if f"/{kind}/" in req.full_url:
                        return Resp(body)
                raise AssertionError(req.full_url)
        fetched = fetch_geonix_proxies(limit=100, opener=Opener())
        self.assertEqual(len(fetched), 3)
        # Health gate keeps reachable only.
        with mock.patch("scraper.check_proxy_tcp",
                        side_effect=lambda proxy, timeout=3.0:
                        "10.0.0.2" not in proxy):
            healthy, count = health_check_proxies(fetched)
        self.assertEqual((len(healthy), count), (2, 2))
        # Env + live toggle: on fetches into rotation, off removes
        # only the Geonix group, manual proxies survive both ways.
        with mock.patch.dict(os.environ, {"GEONIX_PROXIES": "1",
                                          "GEONIX_LIMIT": "50"}):
            cfg = Config.from_env()
        self.assertTrue(cfg.geonix_proxies)
        self.assertEqual(cfg.geonix_limit, 50)
        cfg = Config(db_root="db", proxies=["http://9.9.9.9:3128"])
        s = Scraper(cfg)
        with mock.patch("scraper.fetch_geonix_proxies",
                        return_value=fetched), \
                mock.patch("scraper.health_check_proxies",
                           return_value=(healthy, 2)):
            s.update_config({"geonix_proxies": True})
            s._geonix_thread.join(timeout=5)
        snap = s.snapshot()
        self.assertEqual(snap["geonix"]["count"], 2)
        self.assertEqual(snap["proxy_count"], 3)
        self.assertTrue(any(x["source"] == "geonix"
                            for x in snap["proxies"]))
        s.update_config({"geonix_proxies": False})
        self.assertEqual(s.snapshot()["proxy_count"], 1)
        self.assertEqual(s.snapshot()["geonix"]["count"], 0)
    def test_socks5_fetch_end_to_end(self):
        # Fake SOCKS5 server forwarding to a local HTTP server.
        import socket
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        class H(BaseHTTPRequestHandler):
            def log_message(self, *a): pass
            def do_GET(self):
                body = b"<html>socks ok</html>"
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers(); self.wfile.write(body)
        http_server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=http_server.serve_forever,
                         daemon=True).start()
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0)); listener.listen(1)
        socks_port = listener.getsockname()[1]
        def serve_socks():
            conn, _ = listener.accept()
            greeting = conn.recv(3)
            assert greeting[:2] == b"\x05\x01"
            conn.sendall(b"\x05\x00")
            head = conn.recv(4)
            assert head[:4] == b"\x05\x01\x00\x03"
            host = conn.recv(conn.recv(1)[0]).decode()
            port = int.from_bytes(conn.recv(2), "big")
            upstream = socket.create_connection((host, port))
            conn.sendall(b"\x05\x00\x00\x01\x7f\x00\x00\x01\x00\x00")
            request = conn.recv(65536)
            upstream.sendall(request)
            while True:
                data = upstream.recv(65536)
                if not data:
                    break
                conn.sendall(data)
            conn.close(); upstream.close(); listener.close()
        threading.Thread(target=serve_socks, daemon=True).start()
        try:
            s = Scraper(Config(db_root="db", timeout=5))
            url = (f"http://127.0.0.1:"
                   f"{http_server.server_address[1]}/discuss/")
            html = s._fetch_via_proxy(
                url, f"socks5://127.0.0.1:{socks_port}")
            self.assertIn("socks ok", html)
        finally:
            http_server.shutdown()
    def test_ui_flush_button_and_cache_stats(self):
        with tempfile.TemporaryDirectory() as d:
            cfg = Config(db_root=d, rps=1000, workers=1,
                         cache_mb=5120, cache_flush_mb=5120)
            s = Scraper(cfg, fetcher=fake_fetch)
            server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(s))
            threading.Thread(target=server.serve_forever, daemon=True).start()
            try:
                base = f"http://127.0.0.1:{server.server_address[1]}"
                page = urllib.request.urlopen(base + "/").read().decode()
                self.assertIn("Flush cache to disk", page)
                self.assertIn("RAM cache", page)
                s.store.ensure_counter()
                s.cache.add({"id": 100, "topic_id": 42, "category_id": 7})
                api = json.loads(urllib.request.urlopen(base + "/api").read())
                self.assertEqual(api["cache_posts"], 1)
                self.assertEqual(api["cache_cap_mb"], 5120)
                self.assertFalse((Path(d)/"7.db").exists())
                req = urllib.request.Request(
                    base + "/api/control",
                    data=json.dumps({"action": "flush"}).encode(),
                    headers={"Content-Type": "application/json"})
                self.assertTrue(json.loads(
                    urllib.request.urlopen(req).read())["ok"])
                s.cache.flush_sync("manual")
                self.assertTrue((Path(d)/"7.db").exists())
                health = json.loads(
                    urllib.request.urlopen(base + "/health").read())
                self.assertEqual(health["posts_flushed"], 1)
            finally:
                server.shutdown()


class SqliteColabTests(unittest.TestCase):
    def test_legacy_jsonl_migration_resume(self):
        with tempfile.TemporaryDirectory() as d:
            legacy = Path(d) / "7" / "42"; legacy.mkdir(parents=True)
            (legacy / "100.jsonl").write_text(json.dumps(
                {"id": 100, "topic_id": 42, "category_id": 7,
                 "body_text": "old", "body_bbcode": "[i]old[/i]"}) + "\n")
            s = SqliteStore(d)
            self.assertEqual(s.existing_ids(7, 42), {100})  # pre-migration
            self.assertEqual(s.migrate_legacy(), 1)
            self.assertTrue((Path(d) / "7.db").exists())
            self.assertEqual(s.get_post(7, 100)["body_bbcode"], "[i]old[/i]")
            self.assertTrue((legacy.parent / ".migrated-to-sqlite").exists())
            self.assertEqual(s.migrate_legacy(), 0)          # marked, skip
            self.assertEqual(s.count_all()["posts"], 1)
    def test_batch_flush_topics_and_indexes(self):
        with tempfile.TemporaryDirectory() as d:
            s = SqliteStore(d)
            posts = [{"id": i, "topic_id": 42, "category_id": 7,
                      "author": "alice", "body_text": f"hello {i}",
                      "body_bbcode": f"hello {i}", "position": i,
                      "topic_title": "Hi", "topic_author": "alice"}
                     for i in range(100, 130)]
            self.assertEqual(s.write_posts(7, posts), (30, 0))
            self.assertEqual(s.write_posts(7, posts), (0, 30))
            import sqlite3
            conn = sqlite3.connect(str(Path(d) / "7.db"))
            idx = {r[1] for r in conn.execute("PRAGMA index_list(posts)")}
            self.assertTrue({"idx_posts_topic", "idx_posts_author",
                             "idx_posts_created"} <= idx)
            self.assertEqual(conn.execute(
                "SELECT title FROM topics WHERE id=42").fetchone()[0], "Hi")
            self.assertEqual(len(s.search(7, "hello")), 30)
    def test_colab_config(self):
        import os
        from unittest import mock
        from scraper import COLAB_DRIVE_ROOT
        with mock.patch.dict(os.environ, {"COLAB": "1"}):
            c = Config.from_env()
        self.assertTrue(c.colab)
        self.assertEqual(c.db_root, COLAB_DRIVE_ROOT)
        self.assertEqual(c.auto_flush_seconds, 300.0)
        self.assertEqual(c.cache_mb, 1024.0)
    def test_drive_safe_no_wal_no_mmap(self):
        # Drive FUSE mount: WAL/mmap unsafe, must use rollback journal.
        with tempfile.TemporaryDirectory() as d:
            s = SqliteStore(d, drive_safe=True)
            s.write_posts(7, [{"id": 1, "topic_id": 42, "category_id": 7,
                               "author": "a", "body_text": "x",
                               "body_bbcode": "x", "position": 1}])
            conn, _ = s._conn(7)
            self.assertEqual(conn.execute(
                "PRAGMA journal_mode").fetchone()[0], "truncate")
            self.assertEqual(conn.execute(
                "PRAGMA mmap_size").fetchone()[0], 0)
            s.checkpoint()  # must not error without WAL
            self.assertEqual(s.count_all()["posts"], 1)
            self.assertFalse((Path(d) / "7.db-wal").exists())
