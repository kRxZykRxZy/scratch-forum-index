"""Loader for the optional C++ hot-components library (cpp/forum_hot.cpp).

The library accelerates forum HTML parsing (incl. HTML->BBCode/text
and in-page dedupe), generic row dedupe, and the latest-posts cache
index. It is strictly optional: if the shared library is missing,
fails to load, or a call fails, callers fall back to the original
Python implementations, so Render free / Windows local keep working
with or without a compiler.

Build it with ``python3 cpp/build.py``, or let app startup compile
it in the background (ensure_built; Render build/start commands are
unchanged and failure is non-fatal). Set FORUM_HOT=0 to disable,
FORUM_HOT_LIB=/path/to/forum_hot.so to point elsewhere.
"""
from __future__ import annotations

import array
import ctypes
import json
import os
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone

_lock = threading.Lock()
_lib = None
_tried = False
_warned = False
_retry_after = 0.0


def _candidates() -> list[str]:
    names = ("forum_hot.so", "forum_hot.dll", "forum_hot.dylib")
    paths = []
    explicit = os.environ.get("FORUM_HOT_LIB", "").strip()
    if explicit:
        return [explicit]  # explicit path is authoritative
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if getattr(sys, "_MEIPASS", None):  # PyInstaller onefile
        for name in names:
            paths.append(os.path.join(sys._MEIPASS, "cpp", name))
    for name in names:
        paths.append(os.path.join(root, "cpp", name))
        paths.append(os.path.join(root, name))
    return paths


def _load():
    global _lib, _tried, _retry_after
    # Env switches are honoured on every call, not just first load.
    if os.environ.get("FORUM_HOT", "").strip().lower() in (
            "0", "false", "no", "off"):
        return None
    explicit = os.environ.get("FORUM_HOT_LIB", "").strip()
    if explicit and not os.path.isfile(explicit):
        return None
    if _tried and (_lib is not None
                   or time.monotonic() < _retry_after):
        return _lib
    with _lock:
        if _tried and (_lib is not None
                       or time.monotonic() < _retry_after):
            return _lib
        _tried = True
        # Missing library may appear later (background startup
        # build); retry at most every 10s instead of never.
        _retry_after = time.monotonic() + 10
        for path in _candidates():
            if not os.path.isfile(path):
                continue
            try:
                lib = ctypes.CDLL(path)
                _bind(lib)
                if lib.fh_version() != b"1":
                    continue
                _lib = lib
                return _lib
            except Exception:
                continue
        return None


def _bind(lib) -> None:
    cstr = ctypes.c_char_p
    i64 = ctypes.c_int64
    lib.fh_version.restype = cstr
    lib.fh_free.argtypes = [ctypes.c_void_p]
    for name, args in (
            ("fh_parse_posts", [cstr, i64, i64, i64, i64, cstr]),
            ("fh_parse_topic_list", [cstr, i64, cstr]),
            ("fh_parse_categories", [cstr, cstr]),
            ("fh_parse_topic_title", [cstr]),
            ("fh_normalize_date", [cstr, cstr]),
            ("fh_html_fragment_to_bbcode", [cstr]),
            ("fh_html_fragment_to_text", [cstr]),
            ("fh_dedupe_json", [cstr, cstr]),
            ("fh_cache_add", [ctypes.c_void_p, cstr]),
            ("fh_cache_refresh", [ctypes.c_void_p, cstr]),
            ("fh_cache_latest_ids", [ctypes.c_void_p, i64, i64]),
            ("fh_cache_ordered_ids",
             [ctypes.c_void_p, cstr, i64, ctypes.c_int]),
            ("fh_cache_stats", [ctypes.c_void_p])):
        fn = getattr(lib, name)
        fn.argtypes = args
        fn.restype = ctypes.c_void_p
    # Optional newer export: skip BBCode conversion in C++ during
    # backfill. Old .so without it still loads (Python strips).
    v2 = getattr(lib, "fh_parse_posts_v2", None)
    if v2 is not None:
        v2.argtypes = [cstr, i64, i64, i64, i64, cstr, i64]
        v2.restype = ctypes.c_void_p
    lib.fh_max_page.argtypes = [cstr]
    lib.fh_max_page.restype = i64
    bin_args = [ctypes.c_void_p, i64, ctypes.POINTER(i64), cstr,
                ctypes.POINTER(i64), ctypes.POINTER(i64),
                ctypes.POINTER(i64), ctypes.POINTER(i64),
                ctypes.POINTER(i64), ctypes.POINTER(i64),
                ctypes.POINTER(i64), ctypes.POINTER(i64)]
    for name in ("fh_cache_add_bin2", "fh_cache_refresh_bin2"):
        fn = getattr(lib, name)
        fn.argtypes = bin_args
        fn.restype = i64
    lib.fh_dedupe_ids.argtypes = [ctypes.POINTER(i64), i64,
                                  ctypes.POINTER(i64)]
    lib.fh_dedupe_ids.restype = i64
    lib.fh_cache_create.argtypes = [i64, i64]
    lib.fh_cache_create.restype = ctypes.c_void_p
    lib.fh_cache_destroy.argtypes = [ctypes.c_void_p]


def available() -> bool:
    return _load() is not None


def ensure_built() -> bool:
    """Compile the C++ library if missing; never raises.

    Run in a background thread at app startup so Render's existing
    build/start commands stay unchanged and the site serves
    immediately on the Python fallback while compiling. Returns
    True when the library is available afterwards.
    """
    global _tried, _retry_after
    if os.environ.get("FORUM_HOT", "").strip().lower() in (
            "0", "false", "no", "off"):
        return False
    if os.environ.get("FORUM_HOT_LIB", "").strip():
        return available()
    if available():
        return True
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    script = os.path.join(root, "cpp", "build.py")
    try:
        result = subprocess.run(
            [sys.executable, script, "--quiet"],
            capture_output=True, text=True, timeout=600)
    except Exception as exc:
        print(f"cpp hot components: startup build skipped ({exc}); "
              "using Python", file=sys.stderr)
        return False
    with _lock:
        _tried = False
        _retry_after = 0.0
    built = available()
    print("cpp hot components: "
          + ("built at startup" if built
             else "no compiler/build failed; using Python fallback"),
          flush=True)
    return built


def _warn_once(exc: BaseException) -> None:
    global _warned
    if not _warned:
        _warned = True
        print(f"cpp hot components unavailable, using Python: {exc}",
              file=sys.stderr)


def _call_json(name: str, *args):
    """Call a char*-returning function; parse JSON or return None."""
    lib = _load()
    if lib is None:
        return None
    ptr = None
    try:
        encoded = tuple(
            arg.encode("utf-8") if isinstance(arg, str) else arg
            for arg in args)
        ptr = getattr(lib, name)(*encoded)
        if not ptr:
            return None
        return json.loads(ctypes.cast(ptr, ctypes.c_char_p).value)
    except Exception as exc:  # never let the accelerator break scraping
        _warn_once(exc)
        return None
    finally:
        if ptr:
            lib.fh_free(ptr)


def _call_text(name: str, *args):
    lib = _load()
    if lib is None:
        return None
    ptr = None
    try:
        encoded = tuple(
            arg.encode("utf-8") if isinstance(arg, str) else arg
            for arg in args)
        ptr = getattr(lib, name)(*encoded)
        if not ptr:
            return None
        return ctypes.cast(ptr, ctypes.c_char_p).value.decode("utf-8")
    except Exception as exc:
        _warn_once(exc)
        return None
    finally:
        if ptr:
            lib.fh_free(ptr)


def _today() -> str:
    return datetime.now(timezone.utc).date().isoformat()


def parse_posts(html: str, topic_id: int, category_id: int = 0,
                page: int = 1, per_page: int = 20,
                include_bbcode: bool = True):
    lib = _load()
    if lib is not None and hasattr(lib, "fh_parse_posts_v2"):
        return _call_json("fh_parse_posts_v2", html, int(topic_id),
                          int(category_id), int(page), int(per_page),
                          _today(), 1 if include_bbcode else 0)
    result = _call_json("fh_parse_posts", html, int(topic_id),
                        int(category_id), int(page), int(per_page),
                        _today())
    if result is not None and not include_bbcode:
        # Old library converted anyway; still store text-only.
        for post in result:
            post["body_bbcode"] = ""
    return result


def parse_topic_list(html: str, category_id: int):
    return _call_json("fh_parse_topic_list", html, int(category_id),
                      _today())


def parse_categories(html: str):
    return _call_json("fh_parse_categories", html, _today())


def parse_topic_title(html: str):
    return _call_text("fh_parse_topic_title", html)


def normalize_date(text: str, now=None):
    day = now.date().isoformat() if now is not None else _today()
    return _call_text("fh_normalize_date", text, day)


def max_page(html: str):
    lib = _load()
    if lib is None:
        return None
    try:
        return int(lib.fh_max_page(html.encode("utf-8")))
    except Exception as exc:
        _warn_once(exc)
        return None


def html_fragment_to_bbcode(html: str):
    return _call_text("fh_html_fragment_to_bbcode", html)


def html_fragment_to_text(html: str):
    return _call_text("fh_html_fragment_to_text", html)


def dedupe_rows(rows: list[dict], key: str = "id"):
    """Dedupe by key, first-insertion order, last value wins.

    Integer keys go through the binary C++ path (winner indices);
    anything else returns None so the caller uses the Python dict,
    which beats JSON round-tripping whole rows."""
    lib = _load()
    if lib is None or not rows:
        return None
    try:
        ids = array.array("q", (row[key] for row in rows))
    except (KeyError, TypeError, OverflowError):
        return None
    out = array.array("q", bytes(8 * len(rows)))
    try:
        count = lib.fh_dedupe_ids(
            (ctypes.c_int64 * len(ids)).from_buffer(ids), len(ids),
            (ctypes.c_int64 * len(out)).from_buffer(out))
    except Exception as exc:
        _warn_once(exc)
        return None
    if count < 0:
        return None
    return [rows[i] for i in out[:count]]


class CppCacheIndex:
    """Opaque C++ cache index handle (see cpp/forum_hot.cpp)."""

    def __init__(self, max_bytes: int, body_chars: int):
        lib = _load()
        if lib is None:
            raise RuntimeError("cpp hot library unavailable")
        self._lib = lib
        self._body_chars = int(body_chars)
        self._count = 0
        self._handle = lib.fh_cache_create(int(max_bytes),
                                           int(body_chars))
        if not self._handle:
            raise RuntimeError("fh_cache_create failed")

    def close(self) -> None:
        if self._handle:
            self._lib.fh_cache_destroy(self._handle)
            self._handle = None

    def __del__(self):  # best effort; explicit close() preferred
        try:
            self.close()
        except Exception:
            pass

    def _binary(self, name: str, posts: list[dict]):
        """Binary-array cache call; JSON fallback for exotic rows.

        other_bytes mirrors LatestPostsCache.estimate_bytes minus
        the two body fields (sent as trimmed UTF-8 byte lengths).
        Large homogeneous batches use comprehension marshaling; the
        size estimate there assumes every row has the first row's
        fields (true for DB/scraper rows)."""
        body_chars = self._body_chars
        try:
            ids = array.array("q", [post["id"] for post in posts])
            created = [(post.get("created_at") or "")
                       for post in posts]
            created_blob = "".join(created).encode("utf-8")
            created_lens = array.array("q", [
                len(c) if c.isascii() else len(c.encode("utf-8"))
                for c in created])
            def body_bytes(field):
                out = []
                for post in posts:
                    body = post.get(field) or ""
                    if len(body) > body_chars:
                        body = body[:body_chars]
                    out.append(len(body) if body.isascii() else
                               len(body.encode("utf-8", "ignore")))
                return array.array("q", out)
            text_bytes = body_bytes("body_text")
            bbcode_bytes = body_bytes("body_bbcode")
            flags = array.array("q", [
                (1 if (len(post.get("body_text") or "") > body_chars
                       or len(post.get("body_bbcode") or "")
                       > body_chars) else 0)
                | (2 if "truncated" in post else 0)
                for post in posts])
            known = {"id", "topic_id", "category_id", "author",
                     "body_text", "body_bbcode", "created_at",
                     "edited_at", "position", "topic_title",
                     "category_name", "truncated"}
            first_keys = set(posts[0]) if posts else set()
            if (len(posts) > 2000 and first_keys <= known
                    and all(len(post) == len(first_keys)
                            for post in posts)):
                def slen(value):
                    if not value:
                        return 0
                    return (len(value) if value.isascii()
                            else len(value.encode("utf-8", "ignore")))
                other = array.array("q", [
                    1024 + slen(post.get("author"))
                    + slen(post.get("created_at"))
                    + slen(post.get("edited_at"))
                    + slen(post.get("topic_title"))
                    + slen(post.get("category_name"))
                    + 32 * (1
                            + (post.get("topic_id") is not None)
                            + (post.get("category_id") is not None)
                            + (post.get("position") is not None)
                            + ("truncated" in post))
                    for post in posts])
            else:
                other = array.array("q")
                for post in posts:
                    size = 1024
                    for field, value in post.items():
                        if field in ("body_text", "body_bbcode"):
                            continue
                        if type(value) is str:
                            size += (len(value) if value.isascii()
                                     else len(value.encode(
                                         "utf-8", "ignore")))
                        elif value is not None:
                            size += 32
                    other.append(size)
        except (KeyError, TypeError, AttributeError, OverflowError):
            result = _call_json(
                "fh_cache_add" if "add" in name else "fh_cache_refresh",
                self._handle, json.dumps(posts, default=str))
            if result is not None:
                self._count = result["count"]
            return result
        n = len(posts)
        try:
            def buf(arr, size=None):
                return (ctypes.c_int64 * (size or n)).from_buffer(arr)
            inserted = array.array("q", bytes(8 * max(n, 1)))
            evicted_cap = self._count + n
            evicted = array.array("q", bytes(8 * max(evicted_cap, 1)))
            counts = array.array("q", bytes(8 * 5))
            rc = getattr(self._lib, name)(
                self._handle, n, buf(ids), created_blob,
                buf(created_lens), buf(text_bytes), buf(bbcode_bytes),
                buf(other), buf(flags),
                buf(inserted), buf(evicted, evicted_cap),
                buf(counts, 5))
            if rc != 0:
                return None
            self._count = counts[3]
            return {"inserted": list(inserted[:counts[0]]),
                    "evicted": list(evicted[:counts[1]]),
                    "retained": counts[2], "count": counts[3],
                    "bytes": counts[4]}
        except Exception as exc:
            _warn_once(exc)
            return None

    def add(self, posts: list[dict]):
        return self._binary("fh_cache_add_bin2", posts)

    def refresh(self, posts: list[dict]):
        return self._binary("fh_cache_refresh_bin2", posts)

    def latest_ids(self, limit: int, offset: int):
        return _call_json("fh_cache_latest_ids", self._handle,
                          int(limit), int(offset))

    def ordered_ids(self, stop_before_key=None):
        if stop_before_key is None:
            return _call_json("fh_cache_ordered_ids", self._handle,
                              "", 0, 0)
        created, pid = stop_before_key
        return _call_json("fh_cache_ordered_ids", self._handle,
                          str(created or ""), int(pid), 1)

    def stats(self):
        return _call_json("fh_cache_stats", self._handle)
