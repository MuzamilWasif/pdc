"""SQLite storage with an FTS5 full-text index.

Synchronisation design: SQLite allows only one writer at a time, so workers
never write to the database themselves.  They put records on a bounded queue
and a single :class:`StorageWriter` thread commits them in batches (the
producer/consumer pattern).  The bounded queue also gives backpressure: if the
disk falls behind, workers block instead of using unbounded memory.
Readers (web app, search) use their own connections; WAL mode lets them read
while the writer writes.
"""

from __future__ import annotations

import json
import queue
import sqlite3
import threading
import time
from contextlib import contextmanager
from typing import Any, Dict, Iterator, List, Optional

SCHEMA = """
PRAGMA journal_mode=WAL;

CREATE TABLE IF NOT EXISTS jobs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at  REAL NOT NULL,
    finished_at REAL,
    status      TEXT NOT NULL,           -- running | finished | stopped | failed
    mode        TEXT, strategy TEXT, workers INTEGER,
    seeds       TEXT,                    -- JSON list
    config      TEXT,                    -- JSON
    pages       INTEGER DEFAULT 0,
    errors      INTEGER DEFAULT 0,
    elapsed     REAL DEFAULT 0,
    summary     TEXT                     -- JSON (metrics, worker stats, timeline)
);

CREATE TABLE IF NOT EXISTS pages (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    url          TEXT NOT NULL UNIQUE,
    final_url    TEXT,
    host         TEXT,
    job_id       INTEGER,
    worker_id    INTEGER,
    depth        INTEGER,
    status       INTEGER,
    content_type TEXT,
    title        TEXT DEFAULT '',
    description  TEXT DEFAULT '',
    headings     TEXT DEFAULT '',
    text         TEXT DEFAULT '',
    word_count   INTEGER DEFAULT 0,
    out_links    INTEGER DEFAULT 0,
    bytes        INTEGER DEFAULT 0,
    fetch_ms     REAL DEFAULT 0,
    fetched_at   REAL,
    error        TEXT,
    pagerank     REAL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_pages_host ON pages(host);
CREATE INDEX IF NOT EXISTS idx_pages_job ON pages(job_id);

CREATE TABLE IF NOT EXISTS links (
    src    TEXT NOT NULL,
    dst    TEXT NOT NULL,
    anchor TEXT,
    PRIMARY KEY (src, dst)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_links_dst ON links(dst);

CREATE VIRTUAL TABLE IF NOT EXISTS pages_fts USING fts5(
    title, description, headings, text, url,
    content='pages', content_rowid='id', tokenize='porter unicode61'
);
CREATE TRIGGER IF NOT EXISTS pages_ai AFTER INSERT ON pages BEGIN
    INSERT INTO pages_fts(rowid, title, description, headings, text, url)
    VALUES (new.id, new.title, new.description, new.headings, new.text, new.url);
END;
CREATE TRIGGER IF NOT EXISTS pages_ad AFTER DELETE ON pages BEGIN
    INSERT INTO pages_fts(pages_fts, rowid, title, description, headings, text, url)
    VALUES ('delete', old.id, old.title, old.description, old.headings, old.text, old.url);
END;
CREATE TRIGGER IF NOT EXISTS pages_au AFTER UPDATE OF title, description, headings, text, url ON pages BEGIN
    INSERT INTO pages_fts(pages_fts, rowid, title, description, headings, text, url)
    VALUES ('delete', old.id, old.title, old.description, old.headings, old.text, old.url);
    INSERT INTO pages_fts(rowid, title, description, headings, text, url)
    VALUES (new.id, new.title, new.description, new.headings, new.text, new.url);
END;

CREATE TABLE IF NOT EXISTS benchmarks (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at REAL NOT NULL,
    status     TEXT NOT NULL,
    params     TEXT,
    results    TEXT
);
"""

PAGE_COLUMNS = ("url", "final_url", "host", "job_id", "worker_id", "depth", "status", "content_type",
                "title", "description", "headings", "text", "word_count", "out_links", "bytes",
                "fetch_ms", "fetched_at", "error")


class Database:
    def __init__(self, path: str = "crawlx.db"):
        self.path = path
        with self.connect() as conn:
            conn.executescript(SCHEMA)

    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=30, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    @contextmanager
    def session(self) -> Iterator[sqlite3.Connection]:
        conn = self.connect()
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()

    # ------------------------------------------------------------------ jobs
    def create_job(self, config: dict) -> int:
        with self.session() as c:
            cur = c.execute(
                "INSERT INTO jobs(created_at, status, mode, strategy, workers, seeds, config) "
                "VALUES (?, 'running', ?, ?, ?, ?, ?)",
                (time.time(), config["mode"], config["strategy"], config["workers"],
                 json.dumps(config["seeds"]), json.dumps(config)))
            return int(cur.lastrowid)

    def finish_job(self, job_id: int, status: str, summary: dict) -> None:
        with self.session() as c:
            c.execute("UPDATE jobs SET status=?, finished_at=?, pages=?, errors=?, elapsed=?, summary=? "
                      "WHERE id=?",
                      (status, time.time(), summary.get("pages", 0), summary.get("errors", 0),
                       summary.get("elapsed", 0), json.dumps(summary), job_id))

    def get_job(self, job_id: int) -> Optional[dict]:
        with self.session() as c:
            row = c.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        return _job_dict(row) if row else None

    def list_jobs(self, limit: int = 20) -> List[dict]:
        with self.session() as c:
            rows = c.execute("SELECT * FROM jobs ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [_job_dict(r) for r in rows]

    def mark_interrupted_jobs(self) -> None:
        """Jobs still 'running' from a previous server process can never finish."""
        with self.session() as c:
            c.execute("UPDATE jobs SET status='failed' WHERE status='running'")
            c.execute("UPDATE benchmarks SET status='failed' WHERE status='running'")

    # ----------------------------------------------------------------- pages
    def write_batch(self, conn: sqlite3.Connection, records: List[Dict[str, Any]]) -> None:
        cols = ", ".join(PAGE_COLUMNS)
        marks = ", ".join("?" for _ in PAGE_COLUMNS)
        updates = ", ".join(f"{c}=excluded.{c}" for c in PAGE_COLUMNS if c != "url")
        ok = [r for r in records if not r.get("error")]
        failed = [r for r in records if r.get("error")]
        if ok:
            conn.executemany(f"INSERT INTO pages({cols}) VALUES ({marks}) ON CONFLICT(url) DO UPDATE SET {updates}",
                             [tuple(r.get(c) for c in PAGE_COLUMNS) for r in ok])
        if failed:  # an error never overwrites a previously good copy of the page
            conn.executemany(f"INSERT INTO pages({cols}) VALUES ({marks}) ON CONFLICT(url) DO NOTHING",
                             [tuple(r.get(c) for c in PAGE_COLUMNS) for r in failed])
        for r in ok:
            conn.execute("DELETE FROM links WHERE src=?", (r["url"],))
            conn.executemany("INSERT OR IGNORE INTO links(src, dst, anchor) VALUES (?, ?, ?)",
                             [(r["url"], dst, anchor) for dst, anchor in r.get("links", [])])

    def get_page(self, page_id: int) -> Optional[dict]:
        with self.session() as c:
            row = c.execute("SELECT * FROM pages WHERE id=?", (page_id,)).fetchone()
            if not row:
                return None
            page = dict(row)
            page["outlinks"] = [dict(r) for r in c.execute(
                "SELECT l.dst, l.anchor, p.id AS page_id, p.title FROM links l "
                "LEFT JOIN pages p ON p.url=l.dst WHERE l.src=? LIMIT 300", (page["url"],))]
            page["inlinks"] = [dict(r) for r in c.execute(
                "SELECT l.src, l.anchor, p.id AS page_id, p.title FROM links l "
                "LEFT JOIN pages p ON p.url=l.src WHERE l.dst=? LIMIT 300", (page["url"],))]
        return page

    def stats(self) -> dict:
        with self.session() as c:
            row = c.execute(
                "SELECT COUNT(*) AS pages, SUM(error IS NULL) AS ok, SUM(error IS NOT NULL) AS errors, "
                "COUNT(DISTINCT host) AS hosts, COALESCE(SUM(word_count),0) AS words, "
                "COALESCE(SUM(bytes),0) AS bytes FROM pages").fetchone()
            links = c.execute("SELECT COUNT(*) FROM links").fetchone()[0]
            jobs = c.execute("SELECT COUNT(*) FROM jobs").fetchone()[0]
        out = {k: (row[k] or 0) for k in row.keys()}
        out.update(links=links, jobs=jobs)
        return out

    def top_hosts(self, limit: int = 15) -> List[dict]:
        with self.session() as c:
            return [dict(r) for r in c.execute(
                "SELECT host, COUNT(*) AS pages FROM pages WHERE error IS NULL "
                "GROUP BY host ORDER BY pages DESC LIMIT ?", (limit,))]

    def clear(self) -> None:
        with self.session() as c:
            c.executescript("DELETE FROM links; DELETE FROM pages; DELETE FROM jobs; DELETE FROM benchmarks;"
                            "INSERT INTO pages_fts(pages_fts) VALUES('rebuild');")

    # ------------------------------------------------------------ benchmarks
    def create_benchmark(self, params: dict) -> int:
        with self.session() as c:
            cur = c.execute("INSERT INTO benchmarks(created_at, status, params, results) VALUES (?, 'running', ?, '[]')",
                            (time.time(), json.dumps(params)))
            return int(cur.lastrowid)

    def update_benchmark(self, bench_id: int, status: str, results: Any) -> None:
        with self.session() as c:
            c.execute("UPDATE benchmarks SET status=?, results=? WHERE id=?",
                      (status, json.dumps(results), bench_id))

    def list_benchmarks(self, limit: int = 10) -> List[dict]:
        with self.session() as c:
            rows = c.execute("SELECT * FROM benchmarks ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [dict(r, params=json.loads(r["params"] or "{}"), results=json.loads(r["results"] or "{}"))
                for r in rows]

    def get_benchmark(self, bench_id: int) -> Optional[dict]:
        with self.session() as c:
            r = c.execute("SELECT * FROM benchmarks WHERE id=?", (bench_id,)).fetchone()
        if not r:
            return None
        return dict(r, params=json.loads(r["params"] or "{}"), results=json.loads(r["results"] or "{}"))


def _job_dict(row: sqlite3.Row) -> dict:
    job = dict(row)
    job["seeds"] = json.loads(job.get("seeds") or "[]")
    job["config"] = json.loads(job.get("config") or "{}")
    job["summary"] = json.loads(job["summary"]) if job.get("summary") else None
    return job


class StorageWriter:
    """Single writer thread: the only code path that writes crawled pages."""

    _STOP = object()

    def __init__(self, db: Optional[Database], batch_size: int = 64, max_queue: int = 2000,
                 flush_interval: float = 0.5):
        self.db = db
        self.batch_size = batch_size
        self.flush_interval = flush_interval
        self.queue: "queue.Queue[Any]" = queue.Queue(maxsize=max_queue)
        self.written = 0
        self.batches = 0
        self.write_seconds = 0.0
        self.error: Optional[BaseException] = None
        self._thread = threading.Thread(target=self._run, name="crawlx-writer", daemon=True)
        self._thread.start()

    def put(self, record: Dict[str, Any]) -> None:
        self.queue.put(record)          # blocks when full -> backpressure

    def close(self) -> None:
        self.queue.put(self._STOP)
        self._thread.join()

    def _run(self) -> None:
        conn = self.db.connect() if self.db else None
        batch: List[Dict[str, Any]] = []
        last_flush = time.monotonic()
        try:
            while True:
                try:
                    item = self.queue.get(timeout=self.flush_interval)
                except queue.Empty:
                    item = None
                if item is not None and item is not self._STOP:
                    batch.append(item)
                due = time.monotonic() - last_flush >= self.flush_interval
                if batch and (len(batch) >= self.batch_size or due or item is self._STOP):
                    self._flush(conn, batch)
                    batch = []
                    last_flush = time.monotonic()
                if item is self._STOP:
                    return
        except BaseException as exc:  # pragma: no cover - surfaced through .error
            self.error = exc
            while True:  # keep draining so producers never dead-lock
                if self.queue.get() is self._STOP:
                    return
        finally:
            if conn is not None:
                conn.close()

    def _flush(self, conn: Optional[sqlite3.Connection], batch: List[Dict[str, Any]]) -> None:
        start = time.perf_counter()
        if conn is not None:
            self.db.write_batch(conn, batch)
            conn.commit()
        self.write_seconds += time.perf_counter() - start
        self.written += len(batch)
        self.batches += 1
