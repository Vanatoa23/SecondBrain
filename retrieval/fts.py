"""Full-text search via PostgreSQL tsvector / tsquery with ts_rank scoring."""

from __future__ import annotations

import re

# Light multilingual stopword set for the OR fallback so filler words don't
# flood partial-match candidates while preserving acronyms & Estonian words.
_FALLBACK_STOPWORDS = frozenset({
    "a", "an", "and", "are", "as", "at", "be", "by", "for", "from", "in",
    "is", "it", "of", "on", "or", "that", "the", "to", "with", "ja", "on",
    "ei", "et", "ka", "kui", "ning", "või", "see", "mis", "kes", "oma",
})
_TOKEN_RE = re.compile(r"[^\W_]+", re.UNICODE)


def _build_or_tsquery(query: str) -> str:
    """Build a safe parameterized 'simple' OR tsquery string from natural text."""
    seen: list[str] = []
    for raw in _TOKEN_RE.findall(query.lower()):
        if len(raw) < 2 or raw in _FALLBACK_STOPWORDS:
            continue
        if raw not in seen:
            seen.append(raw)
        if len(seen) >= 12:
            break
    return " | ".join(seen)


def fts_search(conn, query: str, top_k: int = 20) -> list[dict]:
    """Return top_k nodes matching the query via full-text search.

    1. Primary pass: ``websearch_to_tsquery('english', query)`` (strict AND /
       web operators). Exact all-term matches rank highest.
    2. Fallback pass (only when primary returns fewer than ``top_k`` rows):
       ``to_tsquery('simple', 'tok1 | tok2 | ...')`` so multi-term natural
       questions and non-English (e.g. Estonian) terms still contribute exact
       keyword candidates to hybrid search, with scores scaled by 0.5 so
       strict matches always outrank partial OR matches.
    """
    rows = conn.execute(
        """
        SELECT id, type, title, content, mime_type, source_uri,
               distillation_score, created_at, update_period, metadata,
               ts_rank(
                 to_tsvector('english', content || ' ' || coalesce(title, '')),
                 websearch_to_tsquery('english', %s)
               ) AS score
        FROM knowledge_items
        WHERE to_tsvector('english', content || ' ' || coalesce(title, ''))
              @@ websearch_to_tsquery('english', %s)
        ORDER BY score DESC
        LIMIT %s
        """,
        (query, query, top_k),
    ).fetchall()
    out = [dict(r) for r in rows]
    if len(out) >= top_k:
        return out

    or_query = _build_or_tsquery(query)
    if not or_query:
        return out

    seen_ids = {r["id"] for r in out}
    remaining = top_k - len(out)
    fallback_rows = conn.execute(
        """
        SELECT id, type, title, content, mime_type, source_uri,
               distillation_score, created_at, update_period, metadata,
               (ts_rank(
                 to_tsvector('simple', content || ' ' || coalesce(title, '')),
                 to_tsquery('simple', %s)
               ) * 0.5) AS score
        FROM knowledge_items
        WHERE to_tsvector('simple', content || ' ' || coalesce(title, ''))
              @@ to_tsquery('simple', %s)
        ORDER BY score DESC
        LIMIT %s
        """,
        (or_query, or_query, top_k),
    ).fetchall()
    for r in fallback_rows:
        d = dict(r)
        if d["id"] not in seen_ids:
            seen_ids.add(d["id"])
            out.append(d)
            if len(out) >= top_k:
                break
    return out
