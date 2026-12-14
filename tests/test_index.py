import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index import parser
from forum_index.cache import LatestPostsCache
from forum_index.config import Config
from forum_index.db import Database

CATEGORIES_HTML = """
<html><body>
<h2>Welcome to Scratch</h2>
<table>
<tr><th>Forum</th><th>Topics</th><th>Posts</th><th>Last Post</th></tr>
<tr><td class="tcl"><div class="tclcon"><a href="/discuss/5/">Announcements</a>
Updates from the Scratch Team.</div></td>
<td class="tc2">449</td><td class="tc3">186,947</td>
<td class="tcr"><a href="/discuss/post/111/">May 20, 2022 14:09:41</a> by Leandro_1213</td></tr>
</table>
<h2>Making Scratch Projects</h2>
<table>
<tr><td><a href="/discuss/7/">Help with Scripts</a> Need help?</td>
<td>126134</td><td>773741</td>
<td><a href="/discuss/post/222/">Today 18:04:12</a> by funniarrsonest</td></tr>
</table></body></html>
"""

TOPICS_HTML = """
<table>
<tr><td class="tcl"><span>Sticky:</span>
<a href="/discuss/topic/100/">Read this first</a> by Paddle2See</td>
<td>26</td><td>2208</td>
<td><a href="/discuss/post/900/">Sept. 10, 2026 21:02:14</a> by monkeybob73</td></tr>
<tr><td><a href="/discuss/topic/917813/">My platformer.</a> by FAH24GeKe</td>
<td>1</td><td>14</td>
<td><a href="/discuss/post/901/">Yesterday 23:16:41</a> by Forgthefroog</td></tr>
</table>
<a href="?page=2">2</a><a href="?page=6307">6307</a>
"""

POSTS_HTML = """
<html><head><title>My platformer. - Discuss Scratch</title></head><body>
<div class="post roweven firstpost" id="p8001">
  <div class="posthead"><h2><span><span class="conr">#1</span>
  <a href="/discuss/post/8001/">Dec. 13, 2026 07:42:32</a></span></h2></div>
  <div class="postbody">
    <div class="postleft"><dl><dt><strong>
      <a href="/users/FAH24GeKe/">FAH24GeKe</a></strong></dt></dl></div>
    <div class="postright"><h3>My platformer.</h3>
      <div class="postmsg"><p>How do I improve it?</p></div>
      <div class="postsignature"><p>my cool signature</p></div>
    </div>
  </div>
</div>
<div class="post rowodd" id="p8002">
  <div class="posthead"><h2><span><span class="conr">#2</span>
  <a href="/discuss/post/8002/">Dec. 13, 2026 12:53:02</a></span></h2></div>
  <div class="postbody">
    <div class="postleft"><dl><dt><strong>
      <a href="/users/Forgthefroog/">Forgthefroog</a></strong></dt></dl></div>
    <div class="postright">
      <div class="postmsg"><p>Add coyote time &amp; jump buffering.</p>
      <p>Last edited by Forgthefroog (Dec. 13, 2026 12:55:00)</p></div>
    </div>
  </div>
</div>
</body></html>
"""


class ParserTests(unittest.TestCase):
    def test_categories(self):
        cats = parser.parse_categories(CATEGORIES_HTML)
        self.assertEqual([c["id"] for c in cats], [5, 7])
        self.assertEqual(cats[0]["group_name"], "Welcome to Scratch")
        self.assertEqual(cats[0]["post_count"], 186947)
        self.assertEqual(cats[0]["last_post_at"], "2022-05-20 14:09:41")
        self.assertEqual(cats[1]["last_post_by"], "funniarrsonest")

    def test_topics(self):
        topics = parser.parse_topic_list(TOPICS_HTML, 7)
        self.assertEqual(len(topics), 2)
        self.assertEqual(topics[0]["sticky"], 1)
        self.assertEqual(topics[0]["last_post_at"], "2026-09-10 21:02:14")
        self.assertEqual(topics[1]["author"], "FAH24GeKe")
        self.assertEqual(parser.max_page(TOPICS_HTML), 6307)

    def test_posts(self):
        posts = parser.parse_posts(POSTS_HTML, 917813, 7)
        self.assertEqual([p["id"] for p in posts], [8001, 8002])
        self.assertEqual(posts[0]["author"], "FAH24GeKe")
        self.assertIn("How do I improve it?", posts[0]["body_text"])
        self.assertNotIn("signature", posts[0]["body_text"])
        self.assertEqual(posts[1]["created_at"], "2026-12-13 12:53:02")
        self.assertEqual(parser.parse_topic_title(POSTS_HTML), "My platformer.")

    def test_dates(self):
        self.assertEqual(parser.normalize_date("Dec. 7, 2026 11:11:37"),
                         "2026-12-07 11:11:37")
        self.assertEqual(parser.normalize_date("nonsense"), "")


class DbCacheTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        config = Config()
        config.counterapi_namespace = ""  # hermetic: no real CounterAPI pull
        config.db_flush_seconds = 0  # immediate writes in these tests
        config.turso_url = ""
        config.turso_token = ""
        config.database_path = os.path.join(self.tmp.name, "test.db")
        self.db = Database(config)
        self.db.init_schema()

    def tearDown(self):
        self.tmp.cleanup()

    def test_upsert_dedupe_and_search(self):
        self.db.upsert_categories(parser.parse_categories(CATEGORIES_HTML))
        self.db.upsert_topics(parser.parse_topic_list(TOPICS_HTML, 7))
        posts = parser.parse_posts(POSTS_HTML, 917813, 7)
        self.db.upsert_posts(posts)
        self.db.upsert_posts(posts)  # dedupe: still 2
        self.db.refresh_posts_count()
        self.assertEqual(self.db.stats()["posts"], 2)
        hits = self.db.search_posts(q="coyote")
        self.assertEqual([h["id"] for h in hits], [8002])
        self.assertEqual(hits[0]["topic_title"], "My platformer.")
        self.assertEqual(len(self.db.latest_posts(10)), 2)

    def test_cache_cap_and_search(self):
        cache = LatestPostsCache(max_bytes=100_000_000, body_chars=10)
        cache.refresh([
            {"id": i, "author": "a", "body_text": "x" * 50,
             "created_at": f"2026-01-01 00:00:{i:02d}", "topic_title": "t"}
            for i in range(5)
        ])
        self.assertEqual(len(cache), 5)
        self.assertTrue(all(len(p["body_text"]) == 10 for p in cache.latest(5)))
        cache.add([{"id": 99, "author": "b", "body_text": "hello world",
                    "created_at": "2026-12-13 00:00:00", "topic_title": "Hi"}])
        self.assertEqual(cache.latest(1)[0]["id"], 99)
        self.assertEqual(cache.search(q="hello")[0]["id"], 99)

    def test_state_cursor(self):
        self.db.set_state("category_page:7", "42")
        self.assertEqual(self.db.get_state("category_page:7"), "42")


if __name__ == "__main__":
    unittest.main()
