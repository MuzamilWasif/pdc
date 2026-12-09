"""Analytics over the crawled data: site statistics, link graph, keywords,
autocomplete, spelling suggestions, related pages and exports."""

from __future__ import annotations

import csv
import difflib
import io
import json
import re
import threading
from collections import Counter
from typing import Dict, List, Optional

from .demosite import demo_site_name
from .storage import Database

STOPWORDS = set("""
a about above after again against all am an and any are as at be because been before being below between both
but by can could did do does doing down during each few for from further had has have having he her here hers
him his how i if in into is it its itself just me more most my no nor not now of off on once only or other our
out over own same she should so some such than that the their them then there these they this those through to
too under until up very was we were what when where which while who whom why will with you your yours also may
new one two use used using get like page home article articles com www http https html org net index welcome
practice hub partner related site found not link links read more
""".split())
_WORD = re.compile(r"[a-zA-Z][a-zA-Z'-]{2,}")

_vocab_cache: Dict[str, tuple] = {}
_vocab_lock = threading.Lock()


_names_cache: Dict[str, tuple] = {}
_names_lock = threading.Lock()


def site_names(db: Database) -> Dict[str, str]:
    """``{host: readable website name}``.

    Built-in demo sites get their topic name ("Databases Hub"); other websites
    use the title of their home page ("Quotes to Scrape").  Cached for a few
    seconds because templates ask for many names on one page.
    """
    import time
    key = db.path
    with _names_lock:
        hit = _names_cache.get(key)
        if hit and time.monotonic() - hit[0] < 5:
            return hit[1]
    names: Dict[str, str] = {}
    with db.session() as c:
        for host, title in c.execute(
                "SELECT host, title FROM pages WHERE depth = 0 AND error IS NULL AND title != '' "
                "ORDER BY id"):
            if host not in names:
                clean = re.split(r"\s+[-|\u2013\u2014:]\s+", title.strip())[0].strip()
                names[host] = clean[:48] or host
    for host in list(names):
        names[host] = demo_site_name(host) or names[host]
    with _names_lock:
        _names_cache[key] = (time.monotonic(), names)
    return names


def site_name(db: Database, host: str) -> str:
    return demo_site_name(host) or site_names(db).get(host) or host


def is_local(host: str) -> bool:
    return (host or "").split(":")[0] in ("127.0.0.1", "localhost")


def _where(job_id: Optional[int], prefix: str = "") -> tuple:
    if job_id:
        return f" AND {prefix}job_id = ?", [job_id]
    return "", []


def overview(db: Database, job_id: Optional[int] = None) -> dict:
    w, params = _where(job_id)
    with db.session() as c:
        hosts = [dict(r) for r in c.execute(
            "SELECT host, COUNT(*) AS pages, SUM(error IS NULL) AS ok, SUM(error IS NOT NULL) AS errors, "
            "ROUND(AVG(fetch_ms), 1) AS avg_ms, COALESCE(SUM(word_count), 0) AS words, "
            "COALESCE(SUM(bytes), 0) AS bytes, ROUND(SUM(pagerank), 5) AS rank, MAX(depth) AS max_depth "
            f"FROM pages WHERE 1=1{w} GROUP BY host ORDER BY pages DESC LIMIT 50", params)]
        status = [dict(r) for r in c.execute(
            "SELECT CASE WHEN error LIKE 'blocked by robots%' THEN 'robots.txt' "
            "WHEN status = 0 OR status IS NULL THEN 'network error' "
            "ELSE CAST(status AS TEXT) END AS label, COUNT(*) AS n "
            f"FROM pages WHERE 1=1{w} GROUP BY label ORDER BY n DESC", params)]
        depth = [dict(r) for r in c.execute(
            f"SELECT depth, COUNT(*) AS n FROM pages WHERE depth IS NOT NULL{w} GROUP BY depth ORDER BY depth",
            params)]
        top = [dict(r) for r in c.execute(
            "SELECT p.id, p.title, p.url, p.host, p.pagerank, "
            "(SELECT COUNT(*) FROM links l WHERE l.dst = p.url) AS inlinks "
            f"FROM pages p WHERE p.error IS NULL{_where(job_id, 'p.')[0]} ORDER BY p.pagerank DESC LIMIT 12",
            params)]
        speed = [dict(r) for r in c.execute(
            "SELECT CAST(fetch_ms / 50 AS INTEGER) * 50 AS bucket, COUNT(*) AS n "
            f"FROM pages WHERE error IS NULL{w} GROUP BY bucket ORDER BY bucket LIMIT 40", params)]
        texts = c.execute(
            f"SELECT title, headings, description FROM pages WHERE error IS NULL{w} LIMIT 5000", params).fetchall()
    words = Counter()
    for t in texts:
        for word in _WORD.findall(" ".join(x or "" for x in t).lower()):
            if word not in STOPWORDS and not word.isdigit():
                words[word] += 1
    for h in hosts:
        h["name"] = site_name(db, h["host"])
    for p in top:
        p["site"] = site_name(db, p["host"])
    return {"hosts": hosts, "status": status, "depth": depth, "top_pages": top, "fetch_ms": speed,
            "keywords": [{"word": w_, "n": n} for w_, n in words.most_common(60)]}


def link_graph(db: Database, limit: int = 250, job_id: Optional[int] = None) -> dict:
    w, params = _where(job_id)
    with db.session() as c:
        nodes = [dict(r) for r in c.execute(
            "SELECT id, url, title, host, pagerank, depth FROM pages "
            f"WHERE error IS NULL{w} ORDER BY pagerank DESC LIMIT ?", params + [limit])]
        index = {n["url"]: n["id"] for n in nodes}
        edges = []
        if index:
            marks = ",".join("?" for _ in index)
            for src, dst in c.execute(f"SELECT src, dst FROM links WHERE src IN ({marks})", list(index)):
                if dst in index and dst != src:
                    edges.append([index[src], index[dst]])
    hosts = sorted({n["host"] for n in nodes})
    return {"nodes": nodes, "edges": edges, "hosts": hosts,
            "names": {h: site_name(db, h) for h in hosts}}


def _vocabulary(db: Database) -> tuple:
    """Words from titles/headings (unstemmed) with frequencies, cached per page count."""
    with db.session() as c:
        count = c.execute("SELECT COUNT(*), MAX(id) FROM pages").fetchone()
        key = f"{db.path}:{count[0]}:{count[1]}"
        with _vocab_lock:
            if key in _vocab_cache:
                return _vocab_cache[key]
        words = Counter()
        for title, headings, desc in c.execute(
                "SELECT title, headings, description FROM pages WHERE error IS NULL LIMIT 20000"):
            words.update(_WORD.findall(f"{title} {headings} {desc}".lower()))
    vocab = (words, sorted(words))
    with _vocab_lock:
        _vocab_cache.clear()
        _vocab_cache[key] = vocab
    return vocab


def suggest(db: Database, prefix: str, limit: int = 8) -> List[dict]:
    prefix = prefix.strip()
    if len(prefix) < 2:
        return []
    out: List[dict] = []
    words, _ = _vocabulary(db)
    *head, last = prefix.lower().split()
    base = " ".join(head)
    for word, _n in sorted(((w, n) for w, n in words.items() if w.startswith(last) and w != last),
                           key=lambda x: -x[1])[:4]:
        out.append({"type": "query", "text": f"{base} {word}".strip()})
    with db.session() as c:
        for r in c.execute("SELECT id, title, host FROM pages WHERE error IS NULL AND title LIKE ? "
                           "ORDER BY pagerank DESC LIMIT ?", (f"%{prefix}%", limit - len(out))):
            out.append({"type": "page", "text": r["title"], "id": r["id"], "host": r["host"]})
    return out[:limit]


def did_you_mean(db: Database, query: str) -> Optional[str]:
    words, _ = _vocabulary(db)
    if not words:
        return None
    changed, fixed = False, []
    for token in re.findall(r"\S+", query):
        low = token.lower().strip('"')
        if low.startswith("site:") or low in words or len(low) < 3:
            fixed.append(token)
            continue
        match = difflib.get_close_matches(low, words.keys(), n=1, cutoff=0.75)
        if match:
            fixed.append(match[0])
            changed = True
        else:
            fixed.append(token)
    return " ".join(fixed) if changed else None


def related_pages(db: Database, page: dict, limit: int = 6) -> List[dict]:
    """Pages whose text best matches this page's title words (any of them)."""
    from .search import build_match
    terms = [w for w in _WORD.findall((page.get("title") or "").lower()) if w not in STOPWORDS][:8]
    match = build_match(" ".join(terms), any_term=True) if terms else None
    if not match:
        return []
    with db.session() as c:
        rows = c.execute(
            "SELECT p.id, p.title, p.host, p.url FROM pages_fts JOIN pages p ON p.id = pages_fts.rowid "
            "WHERE pages_fts MATCH ? AND p.error IS NULL AND p.id != ? ORDER BY bm25(pages_fts, 10.0, 4.0, 5.0, 1.0, 3.0) "
            "LIMIT ?", (match, page["id"], limit)).fetchall()
    return [dict(r) for r in rows]


EXPORT_COLUMNS = ["id", "url", "final_url", "host", "depth", "status", "title", "description",
                  "word_count", "out_links", "bytes", "fetch_ms", "pagerank", "worker_id", "job_id", "error"]


def export_pages(db: Database, fmt: str = "csv", job_id: Optional[int] = None, with_text: bool = False) -> str:
    cols = EXPORT_COLUMNS + (["text"] if with_text else [])
    w, params = _where(job_id)
    with db.session() as c:
        rows = [dict(r) for r in c.execute(f"SELECT {', '.join(cols)} FROM pages WHERE 1=1{w} ORDER BY id", params)]
    if fmt == "json":
        return json.dumps(rows, indent=2)
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=cols)
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue()
