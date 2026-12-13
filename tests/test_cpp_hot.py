"""Differential tests: C++ hot components vs Python implementations.

Skips cleanly when the C++ library is not built (Python fallback is
the supported path then); when built, outputs must match exactly.
"""
import os
import unittest
from unittest import mock

from forum_index import cpp_hot, parser
from forum_index.cache import LatestPostsCache
from tests.test_bbcode import RICH_HTML
from tests.test_index import CATEGORIES_HTML, POSTS_HTML, TOPICS_HTML

CPP = cpp_hot.available()


@unittest.skipUnless(CPP, "C++ library not built")
class CppParserParityTests(unittest.TestCase):
    def test_fixtures(self):
        self.assertEqual(parser.parse_categories_py(CATEGORIES_HTML),
                         cpp_hot.parse_categories(CATEGORIES_HTML))
        self.assertEqual(parser.parse_topic_list_py(TOPICS_HTML, 5),
                         cpp_hot.parse_topic_list(TOPICS_HTML, 5))
        self.assertEqual(parser.parse_posts_py(POSTS_HTML, 7, 5),
                         cpp_hot.parse_posts(POSTS_HTML, 7, 5))
        self.assertEqual(parser.parse_posts_py(RICH_HTML, 1, 1),
                         cpp_hot.parse_posts(RICH_HTML, 1, 1))

    def test_entities_and_malformed(self):
        fragments = [
            "a &amp; b &copy; &copy &copyx &notin; &notit; &#65; "
            "&#x41; &#x110000; &#0; &#128; &bogus; &amp",
            "<p>one<p>two <b>bold <i>both</b> italic</i> tail",
            "stray < bracket and <3 hearts <!-- comment --> "
            "<script>var x = '</p>';</script> after",
            "<ul><li>a<li>b</ul><div style='text-align:center'>c</div>",
            "<blockquote><p><cite>bob wrote:</cite>hi [x]</p>"
            "</blockquote><pre class='blocks'>move (10) steps</pre>",
            "incomplete <div class='x",
            "trailing entity &am",
            "<a href='/discuss/topic/9/'>link</a> "
            "<img src='//x/y.png' alt='y'>",
            "<span style='color:red;font-size:20px;"
            "font-weight:bold'>styled</span>",
            "<table><tr><td>a</td><td>b</td></tr></table>",
        ]
        for fragment in fragments:
            with self.subTest(fragment=fragment[:40]):
                node = parser.parse_dom(fragment)
                self.assertEqual(parser.html_to_bbcode(node),
                                 cpp_hot.html_fragment_to_bbcode(fragment))
                self.assertEqual(node.text(),
                                 cpp_hot.html_fragment_to_text(fragment))

    def test_dates_and_max_page(self):
        for value in ("Dec. 13, 2026 07:42:32", "Sept. 10, 2026",
                      "Today 07:42:32", "Yesterday 23:59:59",
                      "2026-12-13 07:42:32", "nonsense", ""):
            self.assertEqual(parser.normalize_date_py(value),
                             cpp_hot.normalize_date(value), value)
        html = '<a href="?page=12">12</a><a href="?page=3">3</a>'
        self.assertEqual(parser.max_page_py(html),
                         cpp_hot.max_page(html))

    def test_topic_title(self):
        html = "<title>Help &amp; stuff - Discuss Scratch</title>"
        self.assertEqual(parser.parse_topic_title_py(html),
                         cpp_hot.parse_topic_title(html))

    def test_dedupe_ids(self):
        rows = [{"id": i % 7, "v": i} for i in range(50)]
        expected = list({r["id"]: r for r in rows}.values())
        self.assertEqual(expected, cpp_hot.dedupe_rows(rows))
        self.assertEqual(expected, parser.dedupe_rows(rows))
        # Missing key: Python fallback keeps the row.
        rows.append({"v": 999})
        self.assertEqual(8, len(parser.dedupe_rows(rows)))


def _post(pid, created, body="hello world"):
    return {"id": pid, "topic_id": 1, "author": "alice",
            "body_text": body, "body_bbcode": body,
            "created_at": created, "position": pid}


@unittest.skipUnless(CPP, "C++ library not built")
class CppCacheParityTests(unittest.TestCase):
    def _cache(self, mode, max_bytes=6000):
        cache = LatestPostsCache(max_bytes=max_bytes)
        if mode == "python":
            with cache._lock:
                cache._disable_cpp_locked()
        return cache

    def test_add_refresh_evict_skip_old(self):
        posts = [_post(i, f"2026-01-{i:02d} 00:00:00")
                 for i in range(1, 21)]
        results = {}
        for mode in ("python", "cpp"):
            cache = self._cache(mode)
            retained = cache.refresh(list(reversed(posts)))
            added = cache.add([_post(99, "2026-02-01 00:00:00"),
                               _post(1, "2025-01-01 00:00:00")])
            results[mode] = (
                retained, added, len(cache), cache.approx_bytes(),
                [p["id"] for p in cache.latest(5)],
                [p["id"] for p in cache.search("hello", limit=50)],
                cache.stats()["cached_posts"])
        self.assertEqual(results["python"], results["cpp"])

    def test_adopt(self):
        for mode in ("python", "cpp"):
            with self.subTest(mode=mode):
                source = self._cache(mode)
                source.refresh([_post(i, f"2026-01-{i:02d} 00:00:00")
                                for i in range(1, 6)])
                target = self._cache(mode)
                target.adopt(source)
                self.assertEqual(5, len(target))
                self.assertEqual(
                    [5, 4, 3],
                    [p["id"] for p in target.latest(3)])
                # Source stays usable after adoption.
                source.add([_post(50, "2026-03-01 00:00:00")])
                self.assertEqual(50, source.latest(1)[0]["id"])

    def test_stats_reports_index(self):
        self.assertEqual("cpp", self._cache("cpp").stats()
                         ["cache_index"])
        self.assertEqual("python", self._cache("python").stats()
                         ["cache_index"])


class FallbackTests(unittest.TestCase):
    def test_disabled_env(self):
        with mock.patch.dict(os.environ, {"FORUM_HOT": "0"}):
            self.assertFalse(cpp_hot.available())
        # Parser still works through the Python path.
        self.assertTrue(parser.parse_posts(POSTS_HTML, 7, 5))

    def test_missing_library_falls_back(self):
        with mock.patch.dict(
                os.environ,
                {"FORUM_HOT_LIB": "/nonexistent/forum_hot.so"}):
            self.assertIsNone(cpp_hot.parse_posts(POSTS_HTML, 7, 5))
        self.assertEqual(parser.parse_posts_py(POSTS_HTML, 7, 5),
                         parser.parse_posts(POSTS_HTML, 7, 5))


if __name__ == "__main__":
    unittest.main()
