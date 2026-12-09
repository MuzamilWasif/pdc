"""Search engine: BM25 full-text relevance (SQLite FTS5) combined with PageRank."""

from __future__ import annotations

import html
import math
import re
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from .storage import Database

_TOKEN = re.compile(r"[\w][\w'-]*", re.UNICODE)
# Column weights for bm25(): title, description, headings, text, url
_BM25 = "bm25(pages_fts, 10.0, 4.0, 5.0, 1.0, 3.0)"
PAGERANK_WEIGHT = 0.35
CANDIDATES = 400
_HL_OPEN, _HL_CLOSE = "\x02", "\x03"


@dataclass
class SearchResult:
    id: int
    url: str
    title: str
    host: str
    snippet_html: str
    score: float
    bm25: float
    pagerank: float


@dataclass
class SearchResponse:
    query: str
    total: int
    page: int
    per_page: int
    took_ms: float
    results: List[SearchResult] = field(default_factory=list)
    hosts: List[Dict] = field(default_factory=list)
    mode: str = "all terms"

    @property
    def pages(self) -> int:
        return max(1, math.ceil(self.total / self.per_page))


def build_match(query: str, any_term: bool = False) -> Optional[str]:
    """Turn free text into a safe FTS5 expression.

    Quoted phrases are kept as phrases; other words become prefix terms.
    ``site:host`` is handled separately by the caller.
    """
    parts: List[str] = []
    for phrase in re.findall(r'"([^"]+)"', query):
        words = _TOKEN.findall(phrase)
        if words:
            parts.append('"' + " ".join(words) + '"')
    rest = re.sub(r'"[^"]*"', " ", query)
    for word in _TOKEN.findall(rest):
        word = word.replace('"', "")
        if word.upper() in ("AND", "OR", "NOT", "NEAR"):
            continue
        parts.append(f'"{word}"*' if len(word) > 2 else f'"{word}"')
    if not parts:
        return None
    return (" OR " if any_term else " AND ").join(parts)


def host_filter(host: str, column: str = "host") -> tuple:
    """SQL condition matching a website: the exact host, that host on any port, or a subdomain.

    ``site:example.com`` matches example.com and blog.example.com, but not myexample.com.
    """
    h = host.lower().strip().rstrip("/")
    if "://" in h:
        h = h.split("://", 1)[1].split("/", 1)[0]
    esc = h.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    cond = (f"({column} = ? OR {column} LIKE ? ESCAPE '\\' OR {column} LIKE ? ESCAPE '\\' "
            f"OR {column} LIKE ? ESCAPE '\\')")
    return cond, [h, esc + ":%", "%." + esc, "%." + esc + ":%"]


def _snippet_html(raw: str) -> str:
    escaped = html.escape(raw or "")
    return escaped.replace(_HL_OPEN, "<mark>").replace(_HL_CLOSE, "</mark>")


def search(db: Database, query: str, page: int = 1, per_page: int = 10,
           host: Optional[str] = None, job_id: Optional[int] = None) -> SearchResponse:
    start = time.perf_counter()
    m = re.search(r"\bsite:(\S+)", query)
    if m and not host:
        host = m.group(1).lower()
    text_query = re.sub(r"\bsite:\S+", " ", query).strip()
    response = SearchResponse(query=query, total=0, page=max(1, page), per_page=per_page, took_ms=0)

    rows = []
    with db.session() as conn:
        n_pages = conn.execute("SELECT COUNT(*) FROM pages WHERE error IS NULL").fetchone()[0] or 1
        for any_term in (False, True):
            match = build_match(text_query, any_term)
            if match is None:
                break
            sql = (f"SELECT p.id, p.url, p.title, p.host, p.pagerank, {_BM25} AS rank, "
                   f"snippet(pages_fts, 3, '{_HL_OPEN}', '{_HL_CLOSE}', ' … ', 28) AS snip, "
                   f"p.description "
                   "FROM pages_fts JOIN pages p ON p.id = pages_fts.rowid "
                   "WHERE pages_fts MATCH ? AND p.error IS NULL")
            params: list = [match]
            if host:
                cond, hp = host_filter(host, "p.host")
                sql += " AND " + cond
                params += hp
            if job_id:
                sql += " AND p.job_id = ?"
                params.append(job_id)
            sql += " ORDER BY rank LIMIT ?"
            params.append(CANDIDATES)
            rows = conn.execute(sql, params).fetchall()
            if rows:
                response.mode = "any term" if any_term else "all terms"
                break
        if build_match(text_query) is None and host:
            # no words, only site:host -> browse that website by PageRank
            cond, hp = host_filter(host)
            rows = conn.execute(
                "SELECT id, url, title, host, pagerank, -pagerank AS rank, substr(text, 1, 220) AS snip, "
                f"description FROM pages WHERE error IS NULL AND {cond} ORDER BY pagerank DESC LIMIT ?",
                hp + [CANDIDATES]).fetchall()
            response.mode = "browse"

    scored = []
    for r in rows:
        relevance = -r["rank"]                      # FTS5 bm25 is "lower is better"
        pr_boost = 1.0 + PAGERANK_WEIGHT * math.log1p((r["pagerank"] or 0.0) * n_pages)
        snippet = r["snip"] if _HL_OPEN in (r["snip"] or "") or not r["description"] else r["description"]
        scored.append(SearchResult(
            id=r["id"], url=r["url"], title=r["title"] or r["url"], host=r["host"],
            snippet_html=_snippet_html(snippet), score=relevance * pr_boost,
            bm25=relevance, pagerank=r["pagerank"] or 0.0))
    scored.sort(key=lambda s: s.score, reverse=True)

    counts: Dict[str, int] = {}
    for s in scored:
        counts[s.host] = counts.get(s.host, 0) + 1
    response.hosts = [{"host": h, "count": c} for h, c in sorted(counts.items(), key=lambda x: -x[1])[:10]]
    response.total = len(scored)
    offset = (response.page - 1) * per_page
    response.results = scored[offset:offset + per_page]
    response.took_ms = (time.perf_counter() - start) * 1000
    return response


def compute_pagerank(db: Database, damping: float = 0.85, iterations: int = 50, tol: float = 1e-8) -> int:
    """Power-iteration PageRank over the crawled link graph; stores pages.pagerank."""
    with db.session() as conn:
        ids = {r[0]: i for i, r in enumerate(conn.execute(
            "SELECT url FROM pages WHERE error IS NULL ORDER BY id"))}
        n = len(ids)
        if n == 0:
            return 0
        out_edges: List[List[int]] = [[] for _ in range(n)]
        for src, dst in conn.execute("SELECT src, dst FROM links"):
            s, d = ids.get(src), ids.get(dst)
            if s is not None and d is not None and s != d:
                out_edges[s].append(d)
        rank = [1.0 / n] * n
        for _ in range(iterations):
            new = [(1.0 - damping) / n] * n
            dangling = sum(rank[i] for i in range(n) if not out_edges[i])
            spread = damping * dangling / n
            for i in range(n):
                new[i] += spread
                if out_edges[i]:
                    share = damping * rank[i] / len(out_edges[i])
                    for j in out_edges[i]:
                        new[j] += share
            delta = sum(abs(a - b) for a, b in zip(new, rank))
            rank = new
            if delta < tol:
                break
        conn.executemany("UPDATE pages SET pagerank=? WHERE url=?",
                         [(rank[i], url) for url, i in ids.items()])
        return n
