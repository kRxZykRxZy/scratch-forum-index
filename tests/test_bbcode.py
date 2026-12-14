import os
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index import parser
from forum_index.bbcode import bbcode_to_html, safe_url
from forum_index.cache import LatestPostsCache
from forum_index.config import Config
from forum_index.db import Database

RICH_HTML = """
<html><head><title>T - Discuss Scratch</title></head><body>
<div class="post" id="p9001">
  <div class="posthead"><h2><span><span class="conr">#1</span>
  <a href="/discuss/post/9001/">Dec. 13, 2026 07:42:32</a></span></h2></div>
  <div class="postbody"><div class="postright">
    <div class="postmsg">
      <p><strong>bold</strong> <em>italic</em> <u>under</u> <s>gone</s>
      <span style="color:#ff0000">red</span>
      <span style="font-size:20px">big</span></p>
      <p><a href="/discuss/topic/123/">relative link</a>
      <a href="https://example.com/x">https://example.com/x</a></p>
      <p><img src="//cdn.example.com/pic.png" alt="pic"></p>
      <blockquote><p><cite>alice wrote:</cite>quoted <b>text</b></p></blockquote>
      <div class="codebox"><pre>print("[b]hi[/b]")</pre></div>
      <pre class="blocks">when green flag clicked
move (10) steps</pre>
      <ul><li>one</li><li>two</li></ul>
      <ol type="a"><li>first</li><li>second</li></ol>
      <div style="text-align:center">centred</div>
      <p>literal [b] brackets</p>
      <div class="postsignature"><p>sig here</p></div>
    </div>
  </div></div>
</div>
</body></html>
"""


class HtmlToBbcodeTests(unittest.TestCase):
    def setUp(self):
        self.post = parser.parse_posts(RICH_HTML, 123, 7)[0]
        self.bb = self.post["body_bbcode"]

    def test_inline_tags(self):
        for fragment in ("[b]bold[/b]", "[i]italic[/i]", "[u]under[/u]",
                         "[s]gone[/s]", "[color=#ff0000]red[/color]",
                         "[size=20]big[/size]", "[center]centred[/center]"):
            self.assertIn(fragment, self.bb)

    def test_links_and_images_absolute(self):
        self.assertIn("[url=https://scratch.mit.edu/discuss/topic/123/]"
                      "relative link[/url]", self.bb)
        self.assertIn("[url]https://example.com/x[/url]", self.bb)
        self.assertIn("[img]https://cdn.example.com/pic.png[/img]", self.bb)

    def test_quote_code_scratchblocks_lists(self):
        self.assertIn("[quote=alice]quoted [b]text[/b][/quote]", self.bb)
        self.assertIn('[code]\nprint("[b]hi[/b]")\n[/code]', self.bb)
        self.assertIn("[scratchblocks]\nwhen green flag clicked\n"
                      "move (10) steps\n[/scratchblocks]", self.bb)
        self.assertIn("[list]\n[*]one[/*]\n[*]two[/*]\n[/list]", self.bb)
        self.assertIn("[list=a]\n[*]first[/*]", self.bb)

    def test_signature_dropped_and_brackets_escaped(self):
        self.assertNotIn("sig here", self.bb)
        self.assertNotIn("sig here", self.post["body_text"])
        self.assertIn("literal \\[b\\] brackets".replace("\\]", "]"), self.bb)


class BbcodeRenderTests(unittest.TestCase):
    def test_renders_allowlisted_tags(self):
        html = bbcode_to_html(
            "[b]hi[/b] [quote=alice]yo[/quote] [list][*]a[/*][*]b[/*][/list] "
            "[color=red]x[/color] [size=20]big[/size] [center]c[/center]")
        self.assertIn("<strong>hi</strong>", html)
        self.assertIn("alice wrote:", html)
        self.assertIn("<li>a</li>", html)
        self.assertIn('style="color:red"', html)
        self.assertIn('style="font-size:20px"', html)
        self.assertIn('style="text-align:center"', html)

    def test_xss_is_neutralised(self):
        html = bbcode_to_html(
            '<script>alert(1)</script> [url=javascript:alert(1)]click[/url] '
            '[img]javascript:alert(1)[/img] '
            '[color=red" onclick="alert(1)]x[/color] '
            '[url=https://example.com" onclick="alert(1)]y[/url]')
        self.assertNotIn("<script>", html)
        self.assertIn("&lt;script&gt;", html)
        self.assertNotIn("javascript:", html)
        self.assertNotIn("onclick", html)

    def test_safe_url_schemes(self):
        self.assertEqual(safe_url("javascript:alert(1)"), "")
        self.assertEqual(safe_url("data:text/html,x"), "")
        self.assertEqual(safe_url("/discuss/topic/1/"),
                         "https://scratch.mit.edu/discuss/topic/1/")
        self.assertEqual(safe_url("//example.com/a.png"),
                         "https://example.com/a.png")

    def test_code_is_raw_and_escaped(self):
        html = bbcode_to_html('[code]print("[b]<x>[/b]")[/code]')
        self.assertIn('print(&quot;[b]&lt;x&gt;[/b]&quot;)', html)
        self.assertNotIn("<strong>", html)

    def test_unclosed_and_unknown_tags(self):
        self.assertEqual(bbcode_to_html("[b]hi"), "<strong>hi</strong>")
        self.assertIn("[nope]", bbcode_to_html("[nope]hi[/nope]"))
        self.assertEqual(bbcode_to_html("\\[b] literal"), "[b] literal")


class BbcodeStorageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        config = Config()
        config.counterapi_namespace = ""  # hermetic: no real CounterAPI pull
        config.db_flush_seconds = 0  # immediate writes in these tests
        config.turso_url = ""
        config.turso_token = ""
        config.database_path = os.path.join(self.tmp.name, "test.db")
        self.config = config
        self.db = Database(config)

    def tearDown(self):
        self.tmp.cleanup()

    def test_migration_adds_column_to_old_db(self):
        # Simulate a pre-BBCode database (like the live Turso one).
        conn = sqlite3.connect(self.config.database_path)
        conn.execute("""CREATE TABLE posts (id INTEGER PRIMARY KEY,
            topic_id INTEGER NOT NULL DEFAULT 0, category_id INTEGER DEFAULT 0,
            author TEXT DEFAULT '', body_text TEXT DEFAULT '',
            created_at TEXT DEFAULT '', edited_at TEXT DEFAULT '',
            position INTEGER DEFAULT 0, scraped_at TEXT DEFAULT '')""")
        conn.execute("INSERT INTO posts(id, body_text) VALUES(1, 'old')")
        conn.commit()
        conn.close()
        self.db.init_schema()
        self.db.init_schema()  # idempotent
        cols = {r["name"] for r in self.db.query("PRAGMA table_info(posts)")}
        self.assertIn("body_bbcode", cols)
        self.assertEqual(self.db.post(1)["body_text"], "old")

    def test_upsert_read_search_and_stats(self):
        self.db.init_schema()
        posts = parser.parse_posts(RICH_HTML, 123, 7)
        self.db.upsert_topics([{"id": 123, "category_id": 7, "title": "T",
                                "author": "a", "replies": 5, "views": 50}])
        self.db.upsert_posts(posts)
        # Re-scrape without BBCode must not wipe the stored BBCode.
        self.db.upsert_posts([{**posts[0], "body_bbcode": ""}])
        row = self.db.post(9001)
        self.assertIn("[scratchblocks]", row["body_bbcode"])
        self.assertEqual(self.db.stats()["posts_with_bbcode"], 0)  # full-scan stat removed (Turso read quota)
        self.assertEqual([p["id"] for p in
                          self.db.search_posts(q="scratchblocks")], [9001])
        self.assertEqual(self.db.trending_topics(5)[0]["id"], 123)

    def test_cache_trims_bbcode(self):
        cache = LatestPostsCache(max_bytes=100_000_000, body_chars=10)
        cache.refresh([{"id": 1, "author": "a", "body_text": "x" * 50,
                        "body_bbcode": "[b]" + "y" * 50,
                        "created_at": "2026-01-01 00:00:00"}])
        post = cache.latest(1)[0]
        self.assertEqual(len(post["body_bbcode"]), 10)
        self.assertTrue(post["truncated"])


if __name__ == "__main__":
    unittest.main()
