"""Shared keyword-search semantics for cache, write buffer and DB.

One definition of "matches" everywhere, so a post cannot appear on
page 1 from the cache and vanish (or duplicate) on page 2 from the DB:

- Token queries (letters/digits, spaces, underscores, hyphens,
  apostrophes): the query is split into tokens and EVERY token must
  match as the PREFIX of a word in the post body, BBCode, author or
  topic title. ``platfor`` finds "platformer"; ``form`` does not
  (mid-word substring search is gone -- it was the unindexable
  ``LIKE '%q%'`` full scan). ``coyote time`` finds posts containing
  both words anywhere, in any field, in any order. Underscores and
  hyphens separate words, so ``griff_patch`` matches author
  "griff_patch". At most MAX_TOKENS tokens are used.
- Anything else (``[scratchblocks]``, a URL, ``c++``): literal
  case-insensitive substring match, as before. These go through the
  LIKE path in the DB (slower, but exact) and substring checks in the
  cache/buffer.

The DB implements token queries with an FTS5 prefix index when
available and falls back to per-token LIKE (a superset: it also
matches mid-word) when FTS5 is unavailable, so search never breaks.
"""
from __future__ import annotations

import re

MAX_TOKENS = 16

_TOKEN_RE = re.compile(r"[^\W_]+", re.UNICODE)
_TOKEN_QUERY_RE = re.compile(r"[\w\s'’\-]+", re.UNICODE)


def query_tokens(q: str) -> list[str]:
    """Lowercased word tokens of a query (underscore/hyphen split)."""
    return _TOKEN_RE.findall((q or "").lower())[:MAX_TOKENS]


def is_token_query(q: str) -> bool:
    """True if q should use token/prefix semantics (see module doc)."""
    q = (q or "").strip()
    return bool(q) and bool(_TOKEN_QUERY_RE.fullmatch(q)) \
        and bool(query_tokens(q))


def _has_word_prefix(haystack: str, token: str) -> bool:
    start = 0
    while True:
        idx = haystack.find(token, start)
        if idx < 0:
            return False
        if idx == 0 or not haystack[idx - 1].isalnum():
            return True
        start = idx + 1


def matches_query(q: str, *texts: str) -> bool:
    """Does the combined text match q under the shared semantics?"""
    q = (q or "").strip()
    if not q:
        return True
    haystack = " ".join(text or "" for text in texts).lower()
    if is_token_query(q):
        return all(_has_word_prefix(haystack, token)
                   for token in query_tokens(q))
    return q.lower() in haystack


def fts_match_expr(tokens: list[str]) -> str:
    """FTS5 MATCH expression: every token as a quoted prefix term.

    Tokens are alphanumeric by construction (see query_tokens), so
    quoting them needs no escaping and user input cannot inject FTS5
    syntax (AND/OR/NEAR/column filters/quotes)."""
    return " AND ".join(f'"{token}"*' for token in tokens)


def like_pattern(text: str) -> str:
    """Escaped LIKE '%text%' pattern (use with ESCAPE '\\')."""
    return "%" + text.replace("\\", "\\\\").replace("%", "\\%") \
        .replace("_", "\\_") + "%"
