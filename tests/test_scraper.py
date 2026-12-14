import json, sys, tempfile, threading, unittest, urllib.request
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scraper import (Config, FileStore, Scraper, parse_categories,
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
            post = {"id": 100, "topic_id": 42, "category_id": 7, "body_text": "x"}
            self.assertTrue(s.write_post(post))
            path = Path(d) / "7" / "42" / "100.jsonl"
            self.assertTrue(path.exists())
            self.assertEqual(json.loads(path.read_text())["body_text"], "x")
            self.assertFalse(s.write_post({**post, "body_text": "changed"}))
            self.assertEqual(json.loads(path.read_text())["body_text"], "x")
            self.assertEqual(s.existing_ids(7, 42), {100})
            self.assertEqual(s.count_all(),
                             {"posts": 1, "topics": 1, "categories": 1})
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
            # Missing counter: seeded once from files on disk, then bumped.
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
            self.assertTrue((Path(d)/"7"/"42"/"101.jsonl").exists())
            self.assertEqual((Path(d)/"counter.txt").read_text().strip(), "2")
            self.assertEqual(s.snapshot()["counter_total"], 2)
            # Second run: topic folder has replies+1 files -> no topic fetch.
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
