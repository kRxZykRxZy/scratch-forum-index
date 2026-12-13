"""Benchmark C++ hot components vs the Python implementations.

Usage: python3 cpp/bench.py [rounds]

Generates realistic synthetic forum pages (20 rich posts with quotes,
code, scratchblocks, lists, links, images, signatures), verifies the
C++ and Python outputs are identical, then times both. Also times
cache refresh/add with a 100MB budget and row dedupe.
"""
from __future__ import annotations

import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index import cpp_hot, parser  # noqa: E402
from forum_index.cache import LatestPostsCache  # noqa: E402

BODY = """
<p><strong>bold</strong> <em>italic</em> platformer coyote time &amp;
jump buffering <a href="/discuss/topic/123/">relative link</a>
<a href="https://example.com/x">https://example.com/x</a>
<span style="color:#ff0000">red</span> <span style="font-size:20px">big</span></p>
<blockquote><p><cite>alice wrote:</cite>quoted <b>text</b> with
<a href="/users/bob/">bob</a> and literal [b] brackets</p></blockquote>
<div class="codebox"><pre>print("[b]hi[/b]")  # code &lt;tag&gt;</pre></div>
<pre class="blocks">when green flag clicked
forever
move (10) steps
if &lt;touching [edge v]?&gt; then
turn cw (15) degrees</pre>
<ul><li>one</li><li>two</li><li>three</li></ul>
<ol type="a"><li>first</li><li>second</li></ol>
<p><img src="//cdn.example.com/pic.png" alt="pic"> centred below</p>
<div style="text-align:center">centred text</div>
<p>Some longer prose about making a platformer game in Scratch with
scrolling, enemies, power-ups, levels, checkpoints and a boss fight
at the end. Thanks for any help &hellip; &copy; 2026</p>
<div class="postsignature"><p>my cool signature</p></div>
"""


def posts_page(page: int = 1) -> str:
    posts = []
    for i in range(20):
        pid = 8_000_000 + page * 100 + i
        posts.append(f"""
<div class="post roweven" id="p{pid}">
  <div class="posthead"><h2><span><span class="conr">#{i + 1}</span>
  <a href="/discuss/post/{pid}/">Dec. 13, 2026 07:42:32</a></span></h2></div>
  <div class="postbody">
    <div class="postleft"><dl><dt><strong>
      <a href="/users/user_{i}/">user_{i}</a></strong></dt></dl></div>
    <div class="postright"><h3>Topic title</h3>
      <div class="postmsg">{BODY}</div>
    </div>
  </div>
</div>""")
    return ("<html><head><title>Topic - Discuss Scratch</title></head>"
            f"<body>{''.join(posts)}</body></html>")


def topic_list_page() -> str:
    rows = []
    for i in range(25):
        rows.append(f"""
<tr><td class="tcl"><a href="/discuss/topic/{900000 + i}/">
Topic number {i} about platformers</a> by author_{i}</td>
<td>{i * 37}</td><td>{i * 1234}</td>
<td class="tcr"><a href="/discuss/post/{8000000 + i}/">
Dec. 13, 2026 07:42:32</a> by last_{i}</td></tr>""")
    return f"<table>{''.join(rows)}</table>"


def bench(label: str, fn, rounds: int) -> float:
    fn()  # warm up
    started = time.perf_counter()
    for _ in range(rounds):
        fn()
    elapsed = time.perf_counter() - started
    print(f"  {label:<28} {elapsed / rounds * 1000:8.2f} ms/op "
          f"({rounds / elapsed:8.1f} ops/s)")
    return elapsed


def main() -> int:
    rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 200
    if not cpp_hot.available():
        print("C++ library not built; run python3 cpp/build.py first")
        return 1
    page = posts_page()
    topics = topic_list_page()
    print(f"posts page: {len(page)} bytes, topic list: {len(topics)} bytes")

    py_posts = parser.parse_posts_py(page, 123, 7)
    cpp_posts = cpp_hot.parse_posts(page, 123, 7)
    assert py_posts == cpp_posts, "parse_posts output differs"
    assert parser.parse_topic_list_py(topics, 7) == \
        cpp_hot.parse_topic_list(topics, 7), "topic list differs"
    print("outputs identical: parse_posts, parse_topic_list")

    print("parse_posts (20 rich posts):")
    py = bench("python", lambda: parser.parse_posts_py(page, 123, 7),
               rounds)
    cpp = bench("cpp", lambda: cpp_hot.parse_posts(page, 123, 7), rounds)
    print(f"  speedup: {py / cpp:.1f}x")

    print("parse_topic_list (25 topics):")
    py = bench("python",
               lambda: parser.parse_topic_list_py(topics, 7), rounds)
    cpp = bench("cpp", lambda: cpp_hot.parse_topic_list(topics, 7),
                rounds)
    print(f"  speedup: {py / cpp:.1f}x")

    rows = [{"id": i % 5000, "topic_id": 1, "author": "a",
             "body_text": "x" * 200} for i in range(10000)]
    print("dedupe_rows (10k rows, 5k unique):")
    py = bench("python",
               lambda: list({r["id"]: r for r in rows}.values()), 50)
    cpp = bench("cpp", lambda: cpp_hot.dedupe_rows(rows), 50)
    print(f"  speedup: {py / cpp:.1f}x")

    def make_posts(count, start=0):
        return [{"id": start + i, "topic_id": 1, "author": "author",
                 "body_text": "platformer " * 40,
                 "body_bbcode": "[b]platformer[/b] " * 30,
                 "created_at": f"2026-01-{(i % 28) + 1:02d} "
                               f"{i % 24:02d}:00:00",
                 "position": i} for i in range(count)]

    refresh_posts = make_posts(60_000)
    print("cache refresh (60k posts, 100MB budget):")
    for mode in ("python", "cpp"):
        cache = LatestPostsCache(max_bytes=100_000_000)
        if mode == "python":
            with cache._lock:
                cache._disable_cpp_locked()
        bench(mode, lambda: cache.refresh(refresh_posts), 5)

    print("cache fill via add() batches of 5000 (web refresh path):")
    batches = [refresh_posts[i:i + 5000]
               for i in range(0, len(refresh_posts), 5000)]
    for mode in ("python", "cpp"):
        def fill(mode=mode):
            cache = LatestPostsCache(max_bytes=100_000_000)
            if mode == "python":
                with cache._lock:
                    cache._disable_cpp_locked()
            for batch_posts in batches:
                if cache.add(batch_posts) == 0:
                    break
            return len(cache)
        bench(mode, fill, 5)

    print("cache add (20 posts into full-ish cache):")
    batch = make_posts(20, start=900_000)
    for mode in ("python", "cpp"):
        cache = LatestPostsCache(max_bytes=100_000_000)
        if mode == "python":
            with cache._lock:
                cache._disable_cpp_locked()
        cache.refresh(refresh_posts)
        bench(mode, lambda: cache.add(batch), 200)
    return 0


if __name__ == "__main__":
    sys.exit(main())
