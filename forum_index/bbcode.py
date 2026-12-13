"""Safe BBCode -> HTML rendering for the classic (server-rendered) UI.

Security model: the input is untrusted forum content. Everything is
HTML-escaped by construction — text nodes go through html.escape and
the only tags/attributes emitted are from the fixed allow-list below,
with URLs restricted to http/https (relative paths are resolved
against scratch.mit.edu) and colour/size values validated. There is
no path for raw HTML or javascript: URLs to reach the output.
"""
from __future__ import annotations

import html
import re

_TAG_RE = re.compile(
    r"\\\["                                   # escaped literal [
    r"|\[(/?)([a-zA-Z][a-zA-Z0-9]*)"          # [tag or [/tag
    r"(?:=([^\]\[]*))?\]"                     # optional =attr]
    r"|\[(\*)\]"                              # [*] list item
    r"|\[/(\*)\]")                            # [/*]
_RAW_TAGS = {"code", "scratchblocks", "sb"}
_SIMPLE = {
    "b": ("<strong>", "</strong>"),
    "i": ("<em>", "</em>"),
    "u": ("<u>", "</u>"),
    "s": ("<s>", "</s>"),
    "sub": ("<sub>", "</sub>"),
    "sup": ("<sup>", "</sup>"),
    "center": ('<div style="text-align:center">', "</div>"),
    "left": ('<div style="text-align:left">', "</div>"),
    "right": ('<div style="text-align:right">', "</div>"),
    "justify": ('<div style="text-align:justify">', "</div>"),
    "spoiler": ('<details class="bb-spoiler"><summary>Spoiler</summary>', "</details>"),
}
_KNOWN = set(_SIMPLE) | _RAW_TAGS | {
    "url", "img", "quote", "list", "color", "size", "hr", "wiki",
}


def safe_url(url: str) -> str:
    """Return a safe absolute URL or '' if the scheme is not allowed."""
    url = (url or "").strip().strip('"\'')
    if not url or any(ord(c) < 32 or c in '"\'<> ' for c in url):
        return ""
    if url.startswith("//"):
        url = "https:" + url
    elif url.startswith("/"):
        url = "https://scratch.mit.edu" + url
    if re.match(r"https?://", url, re.I):
        return url
    return ""


def _safe_color(value: str) -> str:
    value = (value or "").strip()
    if re.fullmatch(r"#[0-9a-fA-F]{3}([0-9a-fA-F]{3})?", value):
        return value
    if re.fullmatch(r"[a-zA-Z]{3,20}", value):
        return value.lower()
    m = re.fullmatch(r"rgb\(\s*(\d{1,3})\s*,\s*(\d{1,3})\s*,\s*(\d{1,3})\s*\)", value)
    if m and all(int(g) <= 255 for g in m.groups()):
        return f"rgb({m.group(1)},{m.group(2)},{m.group(3)})"
    return ""


def _safe_size(value: str) -> int:
    try:
        size = float(value)
    except (TypeError, ValueError):
        return 0
    if size <= 7:  # old-style 1..7 font sizes
        size = 10 + size * 2
    return max(8, min(32, int(round(size))))


class _Node:
    __slots__ = ("tag", "attr", "children")

    def __init__(self, tag: str, attr: str = ""):
        self.tag = tag
        self.attr = attr
        self.children: list = []  # _Node | str


def _parse(bbcode: str) -> _Node:
    root = _Node("root")
    stack = [root]
    pos = 0
    while True:
        m = _TAG_RE.search(bbcode, pos)
        if not m:
            break
        if m.start() > pos:
            stack[-1].children.append(bbcode[pos:m.start()])
        pos = m.end()
        token = m.group(0)
        if token == "\\[":
            stack[-1].children.append("[")
            continue
        if m.group(4):  # [*]
            if stack[-1].tag == "li":
                stack.pop()
            item = _Node("li")
            stack[-1].children.append(item)
            stack.append(item)
            continue
        if m.group(5):  # [/*]
            if stack[-1].tag == "li":
                stack.pop()
            continue
        closing, tag, attr = bool(m.group(1)), m.group(2).lower(), m.group(3) or ""
        if tag not in _KNOWN:
            stack[-1].children.append(token)  # unknown tag: literal text
            continue
        if tag == "hr" and not closing:
            stack[-1].children.append(_Node("hr"))
            continue
        if closing:
            # Close the nearest matching open tag (auto-closing inner ones).
            for i in range(len(stack) - 1, 0, -1):
                if stack[i].tag == tag or (tag == "list" and stack[i].tag == "li"):
                    del stack[i:]
                    break
            continue
        node = _Node(tag, attr.strip())
        stack[-1].children.append(node)
        if tag in _RAW_TAGS:
            # Raw content: no tag parsing until the matching close tag,
            # so [code]print("[b]")[/code] keeps its brackets verbatim.
            close = re.search(rf"\[/{tag}\]", bbcode[pos:], re.I)
            if close:
                node.children.append(bbcode[pos:pos + close.start()])
                pos += close.end()
            else:
                node.children.append(bbcode[pos:])
                pos = len(bbcode)
            continue
        stack.append(node)
    if pos < len(bbcode):
        stack[-1].children.append(bbcode[pos:])
    return root


def _plain_text(node: _Node) -> str:
    parts = []
    for child in node.children:
        parts.append(child if isinstance(child, str) else _plain_text(child))
    return "".join(parts)


def _render(node: _Node) -> str:
    out: list[str] = []
    for child in node.children:
        if isinstance(child, str):
            out.append(html.escape(child))
            continue
        tag, attr = child.tag, child.attr
        if tag in _RAW_TAGS:
            label = "Scratchblocks" if tag in ("scratchblocks", "sb") else "Code"
            cls = "bb-scratchblocks" if label == "Scratchblocks" else "bb-code"
            out.append(
                f'<div class="{cls}"><div class="bb-label">{label}</div>'
                f"<pre>{html.escape(_plain_text(child).strip(chr(10)))}</pre></div>")
        elif tag == "hr":
            out.append("<hr>")
        elif tag == "img":
            src = safe_url(_plain_text(child))
            if src:
                out.append(
                    f'<img class="bb-img" src="{html.escape(src, quote=True)}" '
                    f'alt="" loading="lazy" referrerpolicy="no-referrer">')
            # Invalid/blocked image URL: drop it entirely.
        elif tag in ("url", "wiki"):
            href = safe_url(attr or _plain_text(child))
            if tag == "wiki" and not attr:
                href = safe_url(
                    "https://en.scratch-wiki.info/wiki/"
                    + _plain_text(child).strip().replace(" ", "_"))
            inner = _render(child) if attr else html.escape(_plain_text(child))
            if href:
                out.append(
                    f'<a href="{html.escape(href, quote=True)}" '
                    f'target="_blank" rel="noreferrer noopener">{inner}</a>')
            else:
                out.append(inner)
        elif tag == "quote":
            cite = (f'<div class="bb-cite">{html.escape(attr)} wrote:</div>'
                    if attr else "")
            out.append(f'<blockquote class="bb-quote">{cite}{_render(child)}</blockquote>')
        elif tag == "list":
            kind = attr if attr in ("1", "a", "A", "i", "I") else ""
            items = "".join(
                f"<li>{_render(c)}</li>" if isinstance(c, _Node) and c.tag == "li"
                else (html.escape(c) if isinstance(c, str) and c.strip() else "")
                for c in child.children)
            if kind:
                out.append(f'<ol type="{kind}">{items}</ol>')
            else:
                out.append(f"<ul>{items}</ul>")
        elif tag == "li":
            out.append(f"<li>{_render(child)}</li>")
        elif tag == "color":
            color = _safe_color(attr)
            inner = _render(child)
            out.append(f'<span style="color:{color}">{inner}</span>' if color else inner)
        elif tag == "size":
            size = _safe_size(attr)
            inner = _render(child)
            out.append(f'<span style="font-size:{size}px">{inner}</span>' if size else inner)
        elif tag in _SIMPLE:
            open_html, close_html = _SIMPLE[tag]
            out.append(open_html + _render(child) + close_html)
        else:
            out.append(_render(child))
    return "".join(out)


def bbcode_to_html(bbcode: str) -> str:
    """Render BBCode to sanitised HTML (see module security model)."""
    if not bbcode:
        return ""
    return _render(_parse(bbcode))
