"""HTML parsers for scratch.mit.edu/discuss/ (DjangoBB-style markup).

Uses a tiny DOM built on html.parser (stdlib) plus regex fallbacks, so
minor markup changes degrade gracefully instead of breaking the crawl.
"""
from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser

from . import cpp_hot

VOID = {"br", "img", "hr", "meta", "link", "input", "area", "base", "col",
        "embed", "source", "track", "wbr"}


class Node:
    __slots__ = ("tag", "attrs", "children", "parent")

    def __init__(self, tag: str, attrs: dict, parent=None):
        self.tag = tag
        self.attrs = attrs
        self.children: list = []  # Node | str
        self.parent = parent

    @property
    def classes(self) -> list[str]:
        return (self.attrs.get("class") or "").split()

    def iter(self):
        yield self
        for child in self.children:
            if isinstance(child, Node):
                yield from child.iter()

    def find_all(self, tag: str | None = None, cls: str | None = None):
        out = []
        for node in self.iter():
            if tag and node.tag != tag:
                continue
            if cls and cls not in node.classes:
                continue
            out.append(node)
        return out

    def text(self, skip_classes: tuple[str, ...] = ("postsignature", "signature")) -> str:
        parts: list[str] = []

        def walk(node: Node):
            if node.tag in ("script", "style"):
                return
            if any(c in skip_classes for c in node.classes):
                return
            for child in node.children:
                if isinstance(child, str):
                    parts.append(child)
                else:
                    if child.tag in ("br", "p", "div", "li", "blockquote", "pre", "tr"):
                        parts.append("\n")
                    walk(child)
                    if child.tag in ("p", "div", "li", "blockquote", "pre"):
                        parts.append("\n")

        walk(self)
        text = "".join(parts)
        text = re.sub(r"[ \t\r\f\v]+", " ", text)
        text = re.sub(r"\n\s*\n+", "\n\n", text)
        return text.strip()


class _DOMParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.root = Node("root", {})
        self.stack = [self.root]

    def handle_starttag(self, tag, attrs):
        node = Node(tag, dict(attrs), self.stack[-1])
        self.stack[-1].children.append(node)
        if tag not in VOID:
            self.stack.append(node)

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


def parse_dom(html: str) -> Node:
    parser = _DOMParser()
    try:
        parser.feed(html)
    except Exception:
        pass
    return parser.root


# --------------------------------------------------------------------------
# Dates: "Today 16:47:44", "Yesterday 06:23:27", "Dec. 7, 2026 11:11:37",
# "Sept. 10, 2026 21:02:14", "May 20, 2022 14:09:41"
# --------------------------------------------------------------------------

_MONTHS = {m: i + 1 for i, m in enumerate(
    ["jan", "feb", "mar", "apr", "may", "jun",
     "jul", "aug", "sep", "oct", "nov", "dec"])}


def normalize_date_py(text: str, now: datetime | None = None) -> str:
    """Return 'YYYY-MM-DD HH:MM:SS' (UTC) or '' if unparseable."""
    if not text:
        return ""
    now = now or datetime.now(timezone.utc)
    text = " ".join(text.split())
    m = re.search(r"(Today|Yesterday)\s+(\d{1,2}):(\d{2}):(\d{2})", text, re.I)
    if m:
        day = now.date()
        if m.group(1).lower() == "yesterday":
            day -= timedelta(days=1)
        return f"{day.isoformat()} {int(m.group(2)):02d}:{m.group(3)}:{m.group(4)}"
    m = re.search(
        r"([A-Za-z]{3,9})\.?\s+(\d{1,2}),\s+(\d{4})\s+(\d{1,2}):(\d{2}):(\d{2})", text)
    if m:
        month = _MONTHS.get(m.group(1)[:3].lower())
        if month:
            return (f"{m.group(3)}-{month:02d}-{int(m.group(2)):02d} "
                    f"{int(m.group(4)):02d}:{m.group(5)}:{m.group(6)}")
    m = re.search(r"(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2}):(\d{2})", text)
    if m:
        return f"{m.group(1)}-{m.group(2)}-{m.group(3)} {m.group(4)}:{m.group(5)}:{m.group(6)}"
    return ""


def _int(text: str) -> int:
    digits = re.sub(r"[^0-9]", "", text or "")
    return int(digits) if digits else 0


def _by_author(text: str) -> str:
    m = re.search(r"\bby\s+([A-Za-z0-9_\-]+)", text or "")
    return m.group(1) if m else ""


def max_page_py(html: str) -> int:
    pages = [int(n) for n in re.findall(r"[?&]page=(\d+)", html)]
    return max(pages) if pages else 1


# --------------------------------------------------------------------------
# Categories index: /discuss/
# --------------------------------------------------------------------------

KNOWN_GROUPS = (
    "Welcome to Scratch", "Making Scratch Projects", "About Scratch",
    "Interests Beyond Scratch", "Scratch Around the World",
    "Scratch in Other Languages",
)


def parse_categories_py(html: str) -> list[dict]:
    root = parse_dom(html)
    categories: dict[int, dict] = {}
    group = ""
    # Walk in document order, tracking the current group heading.
    # Forum names are headings too, so only accept known group names
    # (heading text may also contain a "Toggle ..." control).
    for node in root.iter():
        if node.tag in ("h2", "h3", "h4"):
            heading = node.text()
            for known in KNOWN_GROUPS:
                if known.lower() in heading.lower():
                    group = known
                    break
        if node.tag != "tr":
            continue
        link = None
        cat_id = 0
        for a in node.find_all("a"):
            m = re.fullmatch(r"/discuss/(\d+)/?", a.attrs.get("href") or "")
            if m:
                link, cat_id = a, int(m.group(1))
                break
        if not link:
            continue
        cells = [c.text() for c in node.children
                 if isinstance(c, Node) and c.tag in ("td", "th")]
        name = link.text().strip()
        description = ""
        if cells:
            description = cells[0].replace(name, "", 1).strip(" \n")
        numbers = [_int(c) for c in cells[1:3]]
        last_cell = cells[-1] if len(cells) > 3 else ""
        categories[cat_id] = {
            "id": cat_id,
            "name": name,
            "description": description,
            "group_name": group,
            "topic_count": numbers[0] if numbers else 0,
            "post_count": numbers[1] if len(numbers) > 1 else 0,
            "last_post_at": normalize_date(last_cell),
            "last_post_by": _by_author(last_cell),
        }
    return list(categories.values())


# --------------------------------------------------------------------------
# Topic list: /discuss/{category_id}/?page=N  (latest activity first)
# --------------------------------------------------------------------------

def parse_topic_list_py(html: str, category_id: int) -> list[dict]:
    root = parse_dom(html)
    topics: dict[int, dict] = {}
    for row in root.find_all("tr"):
        link, topic_id = None, 0
        for a in row.find_all("a"):
            m = re.match(r"/discuss/topic/(\d+)/?", a.attrs.get("href") or "")
            if m and a.text().strip():
                link, topic_id = a, int(m.group(1))
                break
        if not link:
            continue
        cells = [c.text() for c in row.children
                 if isinstance(c, Node) and c.tag in ("td", "th")]
        row_text = row.text()
        author = ""
        if cells:
            author = _by_author(cells[0])
        if not author:
            for a in row.find_all("a"):
                m = re.match(r"/users/([^/]+)/?", a.attrs.get("href") or "")
                if m:
                    author = m.group(1)
                    break
        numbers = [_int(c) for c in cells[1:3]]
        last_cell = cells[-1] if len(cells) > 3 else ""
        topics[topic_id] = {
            "id": topic_id,
            "category_id": category_id,
            "title": link.text().strip(),
            "author": author,
            "replies": numbers[0] if numbers else 0,
            "views": numbers[1] if len(numbers) > 1 else 0,
            "sticky": 1 if ("sticky" in row_text.lower()[:20]
                            or "sticky" in row.classes) else 0,
            "closed": 1 if "closed" in row.classes else 0,
            "last_post_at": normalize_date(last_cell),
            "last_post_by": _by_author(last_cell),
        }
    return list(topics.values())


# --------------------------------------------------------------------------
# HTML -> BBCode (the forum's rendered post body back to source markup)
# --------------------------------------------------------------------------

_SCRATCH_ORIGIN = "https://scratch.mit.edu"
_SKIP_CLASSES = ("postsignature", "signature")


def _absolute_url(url: str) -> str:
    url = (url or "").strip()
    if url.startswith("//"):
        return "https:" + url
    if url.startswith("/"):
        return _SCRATCH_ORIGIN + url
    return url


def _escape_bbcode_text(text: str) -> str:
    # A literal "[" in the post must not be re-read as a tag by the
    # renderer; "\[": is the escape both renderers understand.
    return text.replace("[", "\\[")


def _style_value(style: str, prop: str) -> str:
    m = re.search(rf"(?:^|;)\s*{re.escape(prop)}\s*:\s*([^;]+)", style or "", re.I)
    return m.group(1).strip() if m else ""


def _wrap(tag: str, inner: str, attr: str = "") -> str:
    if not inner.strip():
        return inner
    open_tag = f"[{tag}={attr}]" if attr else f"[{tag}]"
    return f"{open_tag}{inner}[/{tag}]"


def _raw_text(node: Node) -> str:
    """Verbatim text of a code/scratchblocks block (no markup)."""
    parts: list[str] = []

    def walk(n: Node):
        for child in n.children:
            if isinstance(child, str):
                parts.append(child)
            elif child.tag == "br":
                parts.append("\n")
            else:
                walk(child)

    walk(node)
    return "".join(parts).strip("\n")


def _is_scratchblocks(node: Node) -> bool:
    classes = " ".join(node.classes).lower()
    return ("scratchblocks" in classes or "bb-scratchblocks" in classes
            or re.search(r"(^|\s)blocks(\s|$)", classes) is not None)


def _quote_author(node: Node) -> tuple[str, Node | None]:
    """DjangoBB quotes: <blockquote><p><cite>user wrote:</cite>…</p></blockquote>"""
    for cite in node.find_all("cite"):
        m = re.match(r"\s*(.+?)\s+wrote:\s*$", cite.text().strip())
        if m:
            return m.group(1).strip(), cite
    return "", None


def html_to_bbcode(node: Node) -> str:
    """Convert a rendered post-body DOM node back to BBCode source.

    Handles b/i/u/s, url, img, quote(=author), code, scratchblocks,
    list/list=1|a|A|i|I with [*] items, color, size, center/left/right,
    sub/sup, spoiler and paragraphs. Unknown tags keep their text.
    Signatures and script/style are dropped, matching body_text.
    """
    def convert(n: Node, skip: Node | None = None) -> str:
        if n is skip or n.tag in ("script", "style"):
            return ""
        if any(c in _SKIP_CLASSES for c in n.classes):
            return ""
        tag = n.tag
        style = n.attrs.get("style") or ""

        if tag == "br":
            return "\n"
        if tag == "hr":
            return "\n[hr]\n"
        if tag == "img":
            src = _absolute_url(n.attrs.get("src") or "")
            alt = (n.attrs.get("alt") or "").strip()
            # Smilies render as images; the BBCode source was the emoticon.
            if alt and ("smilie" in src or "emoticon" in src):
                return _escape_bbcode_text(alt)
            return f"[img]{src}[/img]" if src else _escape_bbcode_text(alt)
        if _is_scratchblocks(n):
            return f"\n[scratchblocks]\n{_raw_text(n)}\n[/scratchblocks]\n"
        if tag == "pre" or "codebox" in n.classes:
            return f"\n[code]\n{_raw_text(n)}\n[/code]\n"
        if tag == "code":
            return _wrap("code", _raw_text(n))

        inner = "".join(
            _escape_bbcode_text(child) if isinstance(child, str)
            else convert(child, skip)
            for child in n.children)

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
            href = _absolute_url(n.attrs.get("href") or "")
            text = inner.strip()
            if not href:
                return inner
            if text == href or text == href.rstrip("/"):
                return f"[url]{href}[/url]"
            return _wrap("url", inner, href)
        if tag == "blockquote":
            author, cite = _quote_author(n)
            if cite is not None:
                inner = "".join(
                    _escape_bbcode_text(child) if isinstance(child, str)
                    else convert(child, cite)
                    for child in n.children)
            return "\n" + _wrap("quote", inner.strip(), author) + "\n"
        if tag in ("ul", "ol"):
            kind = ""
            if tag == "ol":
                kind = (n.attrs.get("type") or "").strip()
                if kind not in ("1", "a", "A", "i", "I"):
                    list_style = _style_value(style, "list-style-type")
                    kind = {"decimal": "1", "lower-alpha": "a",
                            "upper-alpha": "A", "lower-roman": "i",
                            "upper-roman": "I"}.get(list_style, "1")
            items = []
            for child in n.children:
                if isinstance(child, Node) and child.tag == "li":
                    item = "".join(
                        _escape_bbcode_text(c) if isinstance(c, str)
                        else convert(c, skip)
                        for c in child.children).strip()
                    items.append(f"[*]{item}[/*]")
            open_tag = f"[list={kind}]" if kind else "[list]"
            return f"\n{open_tag}\n" + "\n".join(items) + "\n[/list]\n"
        if tag == "li":
            return f"[*]{inner.strip()}[/*]\n"
        if "spoiler" in n.classes:
            return "\n" + _wrap("spoiler", inner.strip()) + "\n"
        if tag in ("h1", "h2", "h3", "h4", "h5", "h6"):
            return "\n\n" + _wrap("b", inner.strip()) + "\n\n"
        if tag == "p":
            return f"\n\n{inner.strip()}\n\n" if inner.strip() else ""
        if tag == "tr":
            cells = [convert(c, skip).strip() for c in n.children
                     if isinstance(c, Node) and c.tag in ("td", "th")]
            return " | ".join(c for c in cells if c) + "\n"

        # Inline styling carried by span/font/div.
        align = (_style_value(style, "text-align")
                 or (n.attrs.get("align") or "")).lower()
        if align in ("center", "left", "right", "justify") and inner.strip():
            inner = "\n" + _wrap(align, inner.strip()) + "\n"
        color = _style_value(style, "color") or (n.attrs.get("color") or "")
        if color and inner.strip():
            inner = _wrap("color", inner, color.strip())
        size = _style_value(style, "font-size") or (n.attrs.get("size") or "")
        if size and inner.strip():
            numeric = re.sub(r"[^0-9.]", "", size)
            if numeric:
                inner = _wrap("size", inner, numeric.rstrip("."))
        if _style_value(style, "font-weight") in ("bold", "700", "800", "900"):
            inner = _wrap("b", inner)
        if _style_value(style, "font-style") == "italic":
            inner = _wrap("i", inner)
        if "underline" in _style_value(style, "text-decoration"):
            inner = _wrap("u", inner)
        if "line-through" in _style_value(style, "text-decoration"):
            inner = _wrap("s", inner)
        if tag in ("div", "section", "article", "table", "figure"):
            return f"\n{inner}\n" if inner.strip() else inner
        return inner

    bbcode = convert(node)
    bbcode = re.sub(r"[ \t]+\n", "\n", bbcode)
    bbcode = re.sub(r"\n{3,}", "\n\n", bbcode)
    return bbcode.strip()


# --------------------------------------------------------------------------
# Topic posts: /discuss/topic/{id}/?page=N
# --------------------------------------------------------------------------

def parse_topic_title_py(html: str) -> str:
    root = parse_dom(html)
    for tag in ("h1",):
        for node in root.find_all(tag):
            text = node.text().strip()
            if text:
                return text
    for node in root.find_all("title"):
        text = node.text().strip()
        text = re.sub(r"\s*[-|]\s*Discuss Scratch\s*$", "", text)
        if text:
            return text
    return ""


def _post_containers(root: Node) -> list[Node]:
    containers = [
        n for n in root.iter()
        if re.fullmatch(r"p\d+", n.attrs.get("id") or "")
    ]
    if containers:
        # Keep outermost only.
        ids = {id(c) for c in containers}
        return [c for c in containers
                if not any(id(a) in ids for a in _ancestors(c))]
    containers = [n for n in root.iter() if "post" in n.classes]
    ids = {id(c) for c in containers}
    return [c for c in containers
            if not any(id(a) in ids for a in _ancestors(c))]


def _ancestors(node: Node):
    parent = node.parent
    while parent is not None:
        yield parent
        parent = parent.parent


def parse_posts_py(html: str, topic_id: int, category_id: int = 0,
                page: int = 1, per_page: int = 20,
                include_bbcode: bool = True) -> list[dict]:
    # include_bbcode=False (backfill): skip HTML->BBCode entirely;
    # body_text only, body_bbcode='' (UI/search fall back to text,
    # reindex/latest re-scrape fills BBCode in).
    root = parse_dom(html)
    posts: dict[int, dict] = {}
    for container in _post_containers(root):
        post_id = 0
        m = re.fullmatch(r"p(\d+)", container.attrs.get("id") or "")
        if m:
            post_id = int(m.group(1))
        date_text = ""
        for a in container.find_all("a"):
            m = re.match(r"/discuss/post/(\d+)/?", a.attrs.get("href") or "")
            if m:
                if not post_id:
                    post_id = int(m.group(1))
                if a.text().strip():
                    date_text = a.text().strip()
                break
        if not post_id:
            continue

        author = ""
        for node in container.iter():
            if "username" in node.classes and node.text().strip():
                author = node.text().strip().split()[0]
                break
        if not author:
            for a in container.find_all("a"):
                m = re.match(r"/users/([^/]+)/?", a.attrs.get("href") or "")
                if m:
                    author = m.group(1)
                    break

        body_node = None
        for cls in ("postmsg", "entry-content", "post_body", "postbody-content", "message"):
            found = container.find_all(cls=cls)
            if found:
                body_node = found[0]
                break
        if body_node is None:
            # Fallback: the postright cell, minus signature.
            found = container.find_all(cls="postright")
            body_node = found[0] if found else container
        body = body_node.text()
        body_bbcode = html_to_bbcode(body_node) if include_bbcode else ""
        # Strip a leading repeated topic title / "#1" position marker,
        # and the trailing "Last edited by ..." line (kept in edited_at).
        body = re.sub(r"^#\d+\s*", "", body).strip()
        body = re.sub(r"\n*Last edited by\s+\S+\s*\([^)]+\)\s*$", "", body).strip()
        body_bbcode = re.sub(r"^#\d+\s*", "", body_bbcode).strip()
        body_bbcode = re.sub(
            r"\n*Last edited by\s+\S+\s*\([^)]+\)\s*$", "", body_bbcode).strip()

        position = 0
        m = re.search(r"#(\d+)\b", container.text()[:200])
        if m:
            position = int(m.group(1))

        edited = ""
        m = re.search(r"Last edited by\s+\S+\s*\(([^)]+)\)", container.text())
        if m:
            edited = normalize_date(m.group(1))

        posts[post_id] = {
            "id": post_id,
            "topic_id": topic_id,
            "category_id": category_id,
            "author": author,
            "body_text": body,
            "body_bbcode": body_bbcode,
            "created_at": normalize_date(date_text),
            "edited_at": edited,
            "position": position,
        }
    ordered = sorted(posts.values(),
                     key=lambda p: (p["position"] or 10 ** 9, p["id"]))
    # Position fallback: derive from page + order on the page.
    for index, post in enumerate(ordered):
        if not post["position"]:
            post["position"] = (page - 1) * per_page + index + 1
    return ordered


# --------------------------------------------------------------------------
# Public entry points: C++ hot components when built (cpp/forum_hot.cpp
# via cpp_hot), original Python implementations above as fallback.
# Outputs are identical (differential tests in tests/test_cpp_hot.py).
# --------------------------------------------------------------------------

def normalize_date(text: str, now: datetime | None = None) -> str:
    result = cpp_hot.normalize_date(text, now)
    return result if result is not None else normalize_date_py(text, now)


def max_page(html: str) -> int:
    result = cpp_hot.max_page(html)
    return result if result is not None else max_page_py(html)


def parse_categories(html: str) -> list[dict]:
    result = cpp_hot.parse_categories(html)
    return result if result is not None else parse_categories_py(html)


def parse_topic_list(html: str, category_id: int) -> list[dict]:
    result = cpp_hot.parse_topic_list(html, category_id)
    return (result if result is not None
            else parse_topic_list_py(html, category_id))


def parse_topic_title(html: str) -> str:
    result = cpp_hot.parse_topic_title(html)
    return result if result is not None else parse_topic_title_py(html)


def parse_posts(html: str, topic_id: int, category_id: int = 0,
                page: int = 1, per_page: int = 20,
                include_bbcode: bool = True) -> list[dict]:
    result = cpp_hot.parse_posts(html, topic_id, category_id, page,
                                 per_page,
                                 include_bbcode=include_bbcode)
    return (result if result is not None
            else parse_posts_py(html, topic_id, category_id, page,
                                per_page,
                                include_bbcode=include_bbcode))


def dedupe_rows(rows: list[dict], key: str = "id") -> list[dict]:
    """Dedupe by key: first-insertion order, last value wins."""
    # Python dict dedupe beats serialising rows into C++; the C++
    # dedupe runs where data is already native (parser/cache).
    by_key: dict = {}
    for index, row in enumerate(rows):
        by_key[row.get(key, ("__missing__", index))] = row
    return list(by_key.values())
