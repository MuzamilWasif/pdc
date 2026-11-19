"""The parallel crawl engine.

Three execution modes share one frontier and one storage writer:

``sequential``  one worker in the calling thread - the baseline T(1).
``threads``     N worker threads.  Crawling is I/O bound (waiting for the
                network releases the GIL), so threads overlap network waits.
``processes``   N worker processes (true parallelism, no GIL: HTML parsing
                runs on several CPU cores).  A coordinator in the main process
                owns the frontier and talks to workers through message queues
                (message passing, no shared memory).

Every worker loop is: take task -> fetch -> parse -> report links -> store.
"""

from __future__ import annotations

import logging
import multiprocessing as mp
import queue
import threading
import time
import traceback
from typing import Callable, Dict, List, Optional

from .config import CrawlConfig
from .fetcher import Fetcher, RobotsCache
from .frontier import Frontier, Task
from .metrics import WorkerStats, imbalance
from .parser import parse_html
from .storage import Database, StorageWriter
from .urls import host_of, normalize

log = logging.getLogger("crawlx")

MAX_LINKS_STORED = 500


def crawl_task(fetcher: Fetcher, task: Task, text_chars: int) -> dict:
    """Fetch and parse one URL. Pure function of its inputs -> safe in any worker."""
    started = time.perf_counter()
    res = fetcher.fetch(task.url)
    record = {
        "url": task.url, "final_url": res.final_url, "host": task.host, "depth": task.depth,
        "status": res.status, "content_type": res.content_type, "bytes": res.bytes,
        "fetch_ms": round(res.elapsed_ms, 2), "fetched_at": time.time(), "error": res.error,
        "title": "", "description": "", "headings": "", "text": "", "word_count": 0,
        "out_links": 0, "links": [], "nofollow": False,
    }
    if res.error is None:
        try:
            parsed = parse_html(res.html, res.final_url or task.url, text_chars)
            # a redirect to another URL is also a link we should know about
            links = parsed.links
            final = normalize(res.final_url) if res.final_url else None
            if final and final != task.url:
                links = [(final, "redirect")] + links
            record.update(title=parsed.title, description=parsed.description, headings=parsed.headings,
                          text=parsed.text, word_count=parsed.word_count, out_links=len(links),
                          links=links[:MAX_LINKS_STORED], nofollow=parsed.nofollow)
        except Exception as exc:  # malformed documents must never kill a worker
            record["error"] = f"parse error: {exc}"[:300]
    record["busy_s"] = time.perf_counter() - started
    return record


def _task_tuple(t: Task) -> tuple:
    return (t.url, t.depth, t.parent, t.host, t.partition, t.stolen)


def _process_worker(worker_id: int, config: dict, tasks: "mp.Queue", results: "mp.Queue") -> None:
    """Entry point of a worker process (must be a top-level function for 'spawn')."""
    cfg = CrawlConfig.from_dict(config)
    fetcher = Fetcher(cfg)
    results.put(("ready", worker_id, None))
    try:
        while True:
            item = tasks.get()
            if item is None:
                break
            task = Task(*item)
            try:
                record = crawl_task(fetcher, task, cfg.store_text_chars)
            except Exception as exc:
                record = {"url": task.url, "host": task.host, "depth": task.depth, "error": repr(exc)[:300],
                          "links": [], "busy_s": 0.0, "fetch_ms": 0.0, "bytes": 0}
            results.put(("done", worker_id, (item, record)))
    finally:
        fetcher.close()


class CrawlEngine:
    def __init__(self, config: CrawlConfig, db: Optional[Database] = None,
                 job_id: Optional[int] = None, compute_rank: bool = True):
        self.config = config.validate()
        self.db = db
        self.compute_rank = compute_rank
        self.job_id = job_id
        if db is not None and job_id is None:
            self.job_id = db.create_job(self.config.to_dict())
        self.frontier = Frontier(self.config)
        self.stats = [WorkerStats(i) for i in range(self.config.workers)]
        self._stats_lock = threading.Lock()
        self._stop = threading.Event()
        self.status = "created"
        self.started_at: Optional[float] = None
        self.ended_at: Optional[float] = None
        self.startup_s = 0.0
        self.timeline: List[dict] = []
        self.writer: Optional[StorageWriter] = None
        self.summary: Optional[dict] = None
        self.error: Optional[str] = None
        self.recent: List[dict] = []          # last pages, for the live dashboard
        self.current: List[Optional[str]] = [None] * self.config.workers   # URL each worker is on

    # -------------------------------------------------------------- public
    def run(self) -> dict:
        cfg = self.config
        seeds = [u for u in (normalize(s) for s in cfg.seeds) if u]
        if not seeds:
            raise ValueError("no valid http(s) seed URL")
        self.frontier.add_seeds(seeds)
        self.writer = StorageWriter(self.db)
        self.status = "running"
        self.started_at = time.perf_counter()
        sampler = threading.Thread(target=self._sample, name="crawlx-sampler", daemon=True)
        sampler.start()
        try:
            if cfg.mode == "processes":
                self._run_processes()
            else:
                self._run_threads()
            self.status = "stopped" if self._stop.is_set() else "finished"
        except Exception as exc:
            self.status = "failed"
            self.error = f"{exc}\n{traceback.format_exc()}"
            log.exception("crawl failed")
        finally:
            self.ended_at = time.perf_counter()
            self.frontier.close()
            self.writer.close()
            sampler.join(timeout=2)
        if self.writer.error:
            self.status, self.error = "failed", f"storage error: {self.writer.error}"
        if self.db is not None and self.compute_rank and self.status != "failed":
            from .search import compute_pagerank
            compute_pagerank(self.db)
        self.summary = self._summary()
        if self.db is not None:
            self.db.finish_job(self.job_id, self.status, self.summary)
        return self.summary

    def stop(self) -> None:
        self._stop.set()
        self.frontier.close()

    @property
    def elapsed(self) -> float:
        if self.started_at is None:
            return 0.0
        return (self.ended_at or time.perf_counter()) - self.started_at

    def snapshot(self) -> dict:
        with self._stats_lock:
            workers = [w.to_dict() for w in self.stats]
            recent = list(self.recent[-15:])
        done = sum(w["pages"] for w in workers)
        el = self.elapsed
        return {
            "job_id": self.job_id, "status": self.status, "elapsed": round(el, 3),
            "pages": done, "errors": sum(w["errors"] for w in workers),
            "throughput": round(done / el, 2) if el > 0 else 0.0,
            "workers": workers, "frontier": self.frontier.snapshot(),
            "timeline": self.timeline[-400:], "recent": recent,
            "stored": self.writer.written if self.writer else 0,
            "active": list(self.current),
            "config": self.config.to_dict(), "error": self.error,
        }

    # ------------------------------------------------------- shared logic
    def _handle_result(self, worker_id: int, task: Task, record: dict) -> None:
        links = record.get("links") or []
        if record.get("error") is None and not record.pop("nofollow", False) and task.depth < self.config.max_depth:
            self.frontier.add_links([u for u, _ in links], task.depth + 1, task.url)
        record.pop("nofollow", None)
        busy = record.pop("busy_s", 0.0)
        record.update(job_id=self.job_id, worker_id=worker_id, host=task.host or host_of(task.url))
        self.writer.put(record)                         # may block -> backpressure
        with self._stats_lock:
            w = self.stats[worker_id]
            w.pages += 1
            w.busy_s += busy
            w.fetch_ms += record.get("fetch_ms") or 0.0
            w.bytes += record.get("bytes") or 0
            w.links += len(links)
            w.steals += int(task.stolen)
            if record.get("error"):
                w.errors += 1
            self.recent.append({"url": task.url, "title": record.get("title", ""), "worker": worker_id,
                                "status": record.get("status"), "error": record.get("error"),
                                "ms": record.get("fetch_ms")})
            if len(self.recent) > 50:
                del self.recent[:-50]
        if self.current[worker_id] == task.url:
            self.current[worker_id] = None
        self.frontier.task_done(task)                   # only after links were added

    def _sample(self) -> None:
        while self.status == "running":
            if self.config.time_limit and self.elapsed >= self.config.time_limit and not self._stop.is_set():
                log.info("time limit of %.0fs reached, stopping", self.config.time_limit)
                self.stop()
            with self._stats_lock:
                done = sum(w.pages for w in self.stats)
                errors = sum(w.errors for w in self.stats)
            snap = self.frontier.snapshot()
            self.timeline.append({"t": round(self.elapsed, 2), "pages": done, "errors": errors,
                                  "queued": snap["queued"], "in_flight": snap["in_flight"]})
            time.sleep(0.25)

    # ------------------------------------------------------ threads mode
    def _run_threads(self) -> None:
        robots = RobotsCache(self.config.user_agent, self.config.timeout)  # shared, lock-protected

        def worker(worker_id: int) -> None:
            fetcher = Fetcher(self.config, robots)
            try:
                while not self._stop.is_set():
                    task = self.frontier.pop(worker_id)      # blocks on the condition variable
                    if task is None:
                        return
                    self.current[worker_id] = task.url
                    try:
                        record = crawl_task(fetcher, task, self.config.store_text_chars)
                    except Exception as exc:
                        record = {"url": task.url, "error": repr(exc)[:300], "links": []}
                    self._handle_result(worker_id, task, record)
            finally:
                fetcher.close()

        if self.config.mode == "sequential":
            worker(0)
            return
        threads = [threading.Thread(target=worker, args=(i,), name=f"crawlx-worker-{i}", daemon=True)
                   for i in range(self.config.workers)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

    # ---------------------------------------------------- processes mode
    def _run_processes(self) -> None:
        cfg = self.config
        ctx = mp.get_context("spawn")
        task_queues = [ctx.Queue() for _ in range(cfg.workers)]
        results = ctx.Queue()
        procs = [ctx.Process(target=_process_worker, args=(i, cfg.to_dict(), task_queues[i], results),
                             name=f"crawlx-proc-{i}", daemon=True) for i in range(cfg.workers)]
        for p in procs:
            p.start()
        outstanding: Dict[int, Dict[str, Task]] = {i: {} for i in range(cfg.workers)}
        alive = set(range(cfg.workers))
        ready = set()
        prefetch = 2   # tasks queued per worker: hides queue latency, keeps balance

        try:
            # wait until every process has started (process start-up is pure overhead)
            while len(ready) < cfg.workers and not self._stop.is_set():
                kind, wid, _ = results.get(timeout=60)
                if kind == "ready":
                    ready.add(wid)
            self.startup_s = self.elapsed

            while True:
                for wid in sorted(alive):
                    while len(outstanding[wid]) < prefetch:
                        task = self.frontier.pop(wid, block=False)
                        if task is None:
                            break
                        outstanding[wid][task.url] = task
                        self.current[wid] = task.url
                        task_queues[wid].put(_task_tuple(task))
                if self.frontier.finished():
                    break
                try:
                    kind, wid, payload = results.get(timeout=0.05)
                except queue.Empty:
                    for wid in list(alive):              # fault tolerance: dead worker
                        if not procs[wid].is_alive():
                            alive.discard(wid)
                            log.error("worker process %d died; failing its %d tasks", wid, len(outstanding[wid]))
                            for task in list(outstanding[wid].values()):
                                self._handle_result(wid, task, {"url": task.url, "error": "worker died",
                                                                "links": []})
                            outstanding[wid].clear()
                    if not alive:
                        self.frontier.close()
                        break
                    continue
                if kind == "done":
                    item, record = payload
                    task = outstanding[wid].pop(item[0], None)
                    if task is not None:      # None: already failed when the worker was declared dead
                        self._handle_result(wid, task, record)
        finally:
            for q in task_queues:
                q.put(None)
            for p in procs:
                p.join(timeout=5)
                if p.is_alive():
                    p.terminate()

    # ----------------------------------------------------------- summary
    def _summary(self) -> dict:
        workers = [w.to_dict() for w in self.stats]
        pages = sum(w["pages"] for w in workers)
        errors = sum(w["errors"] for w in workers)
        elapsed = self.elapsed
        busy = [w["busy_s"] for w in workers]
        timeline = self.timeline
        if len(timeline) > 300:
            step = len(timeline) / 300
            timeline = [timeline[int(i * step)] for i in range(300)]
        timeline = timeline + [{"t": round(elapsed, 2), "pages": pages, "errors": errors,
                                "queued": self.frontier.size, "in_flight": 0}]
        return {
            "status": self.status,
            "mode": self.config.mode, "strategy": self.config.strategy, "workers": self.config.workers,
            "pages": pages, "ok": pages - errors, "errors": errors,
            "elapsed": round(elapsed, 4),
            "startup_s": round(self.startup_s, 4),
            "throughput": round(pages / elapsed, 3) if elapsed > 0 else 0.0,
            "avg_fetch_ms": round(sum(w["fetch_ms"] for w in workers) / pages, 2) if pages else 0.0,
            "bytes": sum(w["bytes"] for w in workers),
            "utilization": round(sum(busy) / (elapsed * len(workers)), 4) if elapsed > 0 else 0.0,
            "imbalance_pages": round(imbalance(w["pages"] for w in workers), 4),
            "imbalance_busy": round(imbalance(busy), 4),
            "steals": sum(w["steals"] for w in workers),
            "worker_stats": workers,
            "frontier": self.frontier.snapshot(),
            "storage": {"written": self.writer.written, "batches": self.writer.batches,
                        "write_s": round(self.writer.write_seconds, 4)} if self.writer else {},
            "timeline": timeline,
            "recent": list(self.recent[-15:]),
            "error": self.error,
        }


def run_crawl(config: CrawlConfig, db: Optional[Database] = None,
              progress: Optional[Callable[[dict], None]] = None, interval: float = 1.0) -> dict:
    """Run a crawl in the foreground (CLI).  Ctrl+C stops it gracefully."""
    import signal

    engine = CrawlEngine(config, db)
    done = threading.Event()
    previous = None
    if threading.current_thread() is threading.main_thread():
        previous = signal.signal(signal.SIGINT, lambda *_: engine.stop())

    def report() -> None:
        while not done.wait(interval):
            progress(engine.snapshot())

    if progress is not None:
        threading.Thread(target=report, daemon=True).start()
    try:
        return engine.run()
    finally:
        done.set()
        if previous is not None:
            signal.signal(signal.SIGINT, previous)
