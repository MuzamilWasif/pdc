"""FastAPI web application: crawl dashboard, live monitoring, search and benchmarks."""

from __future__ import annotations

import os
import shutil
import threading
from typing import Dict, Optional

from fastapi import FastAPI, Form, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from ..config import MODES, STRATEGIES, CrawlConfig
from .. import insights
from ..engine import CrawlEngine
from ..search import search
from ..storage import Database

HERE = os.path.dirname(__file__)
ROOT = os.path.dirname(os.path.dirname(HERE))
BUNDLED_DB = os.path.join(ROOT, "deploy", "crawlx-demo.db")

# Serverless hosts (Vercel) freeze the function after the response is sent, so
# background threads cannot keep crawling and only /tmp is writable.  In that
# mode crawls run inside the request with a time budget, and the database
# starts as a copy of a pre-crawled demo index.
SERVERLESS = bool(os.environ.get("VERCEL") or os.environ.get("CRAWLX_SERVERLESS"))
SERVERLESS_LIMITS = {"max_pages": 120, "workers": 16, "time_limit": 40.0}


def default_db_path() -> str:
    if not SERVERLESS:
        return os.environ.get("CRAWLX_DB", "crawlx.db")
    path = "/tmp/crawlx.db"
    if not os.path.exists(path) and os.path.exists(BUNDLED_DB):
        shutil.copyfile(BUNDLED_DB, path)
    return path


class JobManager:
    """Runs crawls and benchmarks in background threads and keeps live engines."""

    def __init__(self, db: Database):
        self.db = db
        self.engines: Dict[int, CrawlEngine] = {}
        self.bench_progress: Dict[int, dict] = {}
        self.races: Dict[int, object] = {}
        self.lock = threading.Lock()

    def start_crawl(self, config: CrawlConfig) -> int:
        if SERVERLESS:
            config.mode = "threads" if config.mode == "processes" else config.mode
            config.max_pages = min(config.max_pages, SERVERLESS_LIMITS["max_pages"])
            config.workers = min(config.workers, SERVERLESS_LIMITS["workers"])
            config.time_limit = SERVERLESS_LIMITS["time_limit"]
            config.block_private = True
        engine = CrawlEngine(config, self.db)
        with self.lock:
            self.engines[engine.job_id] = engine
            # keep finished engines only for the most recent jobs (they hold live data in memory);
            # older jobs are served from the database
            done = [j for j, e in self.engines.items() if e.status not in ("created", "running")]
            for old in sorted(done)[:-10]:
                self.engines.pop(old, None)
        if SERVERLESS:
            engine.run()          # synchronous: the request returns when the crawl is done
        else:
            threading.Thread(target=engine.run, name=f"crawlx-job-{engine.job_id}", daemon=True).start()
        return engine.job_id

    def engine(self, job_id: int) -> Optional[CrawlEngine]:
        with self.lock:
            return self.engines.get(job_id)

    def running(self) -> int:
        with self.lock:
            return sum(1 for e in self.engines.values() if e.status in ("created", "running"))

    def start_race(self, workers: int, pages: int, strategy: str, mode: str) -> dict:
        from ..race import Race
        if SERVERLESS:
            mode = "threads"
            pages = min(pages, 80)
        race = Race(workers=workers, pages=pages, strategy=strategy, mode=mode).start()
        with self.lock:
            self.races[race.id] = race
            for old in sorted(self.races)[:-5]:      # keep the last few races only
                self.races.pop(old, None)
        if SERVERLESS:
            race.wait(timeout=50)                    # serverless: finish inside the request
        return race.snapshot()

    def race(self, race_id: int):
        with self.lock:
            return self.races.get(race_id)

    def start_benchmark(self, params: dict) -> int:
        from ..benchmark import run_benchmark

        bench_id = self.db.create_benchmark(params)
        self.bench_progress[bench_id] = {"stage": "starting"}

        def work() -> None:
            def progress(stage: str, info: dict) -> None:
                self.bench_progress[bench_id] = {"stage": stage, **info}
            try:
                result = run_benchmark(params.get("seeds") or None, progress=progress, **{
                    k: v for k, v in params.items() if k != "seeds"})
                self.db.update_benchmark(bench_id, "finished", result)
            except Exception as exc:  # pragma: no cover - shown in the UI
                self.db.update_benchmark(bench_id, "failed", {"error": str(exc)})
            finally:
                self.bench_progress.pop(bench_id, None)

        threading.Thread(target=work, name=f"crawlx-bench-{bench_id}", daemon=True).start()
        return bench_id


def _int(value, default: int, lo: int, hi: int) -> int:
    try:
        return max(lo, min(hi, int(value)))
    except (TypeError, ValueError):
        return default


def _float(value, default: float, lo: float, hi: float) -> float:
    try:
        return max(lo, min(hi, float(value)))
    except (TypeError, ValueError):
        return default


def create_app(db_path: str | None = None) -> FastAPI:
    db = Database(db_path or default_db_path())
    db.mark_interrupted_jobs()
    jobs = JobManager(db)
    app = FastAPI(title="CrawlX", version="1.0.0")
    app.state.db = db
    app.state.jobs = jobs
    if not SERVERLESS and not os.environ.get("CRAWLX_NO_DEMO"):
        # Start the built-in demo websites with the server, so links to demo pages
        # stored in the database open even before the next demo crawl.
        from ..demosite import shared_demo_sites
        threading.Thread(target=shared_demo_sites, name="crawlx-demo-sites", daemon=True).start()
    templates = Jinja2Templates(directory=os.path.join(HERE, "templates"))
    templates.env.globals["serverless"] = SERVERLESS
    templates.env.globals["limits"] = SERVERLESS_LIMITS
    templates.env.globals["site_name"] = lambda host: insights.site_name(db, host)
    templates.env.globals["is_local"] = insights.is_local
    templates.env.filters["fmt"] = lambda v, d=2: f"{v:,.{d}f}" if isinstance(v, (int, float)) else v
    app.mount("/static", StaticFiles(directory=os.path.join(HERE, "static")), name="static")

    def render(request: Request, name: str, **ctx) -> HTMLResponse:
        return templates.TemplateResponse(request, name, {"active": name.split(".")[0], **ctx})

    # ------------------------------------------------------------ pages
    @app.get("/", response_class=HTMLResponse)
    def index(request: Request, error: str = ""):
        latest = next((b for b in db.list_benchmarks(5) if b["status"] == "finished"), None)
        best = (latest or {}).get("results", {}).get("best") if latest else None
        return render(request, "index.html", stats=db.stats(), jobs_list=db.list_jobs(10),
                      hosts=db.top_hosts(8), modes=MODES, strategies=STRATEGIES,
                      running=jobs.running(), defaults=CrawlConfig(), error=error, best=best,
                      keywords=insights.overview(db)["keywords"][:36])

    @app.post("/crawl")
    def start_crawl(seeds: str = Form(""), mode: str = Form("threads"), workers: str = Form("4"),
                    strategy: str = Form("dynamic"), max_pages: str = Form("200"), max_depth: str = Form("3"),
                    delay: str = Form("0.25"), max_per_domain: str = Form("2"), same_domain: str = Form(None),
                    respect_robots: str = Form(None), use_demo: str = Form(None)):
        seed_list = [s.strip() for s in seeds.replace(",", "\n").splitlines() if s.strip()]
        seed_list = [s if "://" in s else "https://" + s for s in seed_list]
        if use_demo:
            from ..demosite import shared_demo_sites
            seed_list += shared_demo_sites().urls
        try:
            cfg = CrawlConfig(
                seeds=seed_list, mode=mode if mode in MODES else "threads",
                strategy=strategy if strategy in STRATEGIES else "dynamic",
                workers=_int(workers, 4, 1, 64), max_pages=_int(max_pages, 200, 1, 100_000),
                max_depth=_int(max_depth, 3, 0, 50), delay=_float(delay, 0.25, 0, 60),
                max_per_domain=_int(max_per_domain, 2, 1, 64), same_domain=bool(same_domain),
                respect_robots=bool(respect_robots)).validate()
        except ValueError as exc:
            from urllib.parse import quote
            return RedirectResponse(f"/?error={quote(str(exc))}", status_code=303)
        job_id = jobs.start_crawl(cfg)
        return RedirectResponse(f"/jobs/{job_id}", status_code=303)

    @app.get("/jobs/{job_id}", response_class=HTMLResponse)
    def job_page(request: Request, job_id: int):
        job = db.get_job(job_id)
        if not job:
            raise HTTPException(404, "job not found")
        return render(request, "job.html", job=job)

    @app.get("/search", response_class=HTMLResponse)
    def search_page(request: Request, q: str = "", page: int = 1, site: str = ""):
        res = search(db, q, page=max(1, page), host=site or None) if (q.strip() or site) else None
        suggestion = insights.did_you_mean(db, q) if res is not None and q.strip() else None
        keywords = insights.overview(db)["keywords"][:24] if res is None else []
        return render(request, "search.html", q=q, res=res, site=site, stats=db.stats(),
                      suggestion=suggestion, keywords=keywords)

    @app.get("/pages/{page_id}", response_class=HTMLResponse)
    def page_detail(request: Request, page_id: int):
        page = db.get_page(page_id)
        if not page:
            raise HTTPException(404, "page not found")
        return render(request, "page.html", page=page, related=insights.related_pages(db, page))

    @app.get("/benchmark", response_class=HTMLResponse)
    def benchmark_page(request: Request, id: Optional[int] = None):
        benches = db.list_benchmarks(10)
        current = db.get_benchmark(id) if id else next((b for b in benches if b["status"] == "finished"), None)
        return render(request, "benchmark.html", benches=benches, current=current,
                      progress=jobs.bench_progress)

    @app.post("/benchmark")
    def start_benchmark(workers: str = Form("1,2,4,8,16"), modes: list[str] = Form(["threads"]),
                        strategies: list[str] = Form(["static", "dynamic"]), max_pages: str = Form("240"),
                        latency_ms: str = Form("60"), skew: str = Form("3"), repeats: str = Form("1"),
                        seeds: str = Form("")):
        if SERVERLESS:
            raise HTTPException(503, "benchmarks take minutes and cannot run on a serverless host; "
                                     "run `python -m crawlx benchmark` locally")
        worker_list = sorted({_int(w, 1, 1, 64) for w in workers.replace(" ", "").split(",") if w})[:8] or [1, 2, 4]
        params = {
            "workers": worker_list,
            "modes": [m for m in modes if m in ("threads", "processes")] or ["threads"],
            "strategies": [s for s in strategies if s in STRATEGIES] or ["dynamic"],
            "max_pages": _int(max_pages, 240, 10, 5000), "latency_ms": _float(latency_ms, 60, 0, 2000),
            "skew": _float(skew, 3, 1, 20), "repeats": _int(repeats, 1, 1, 5),
            "seeds": [s.strip() for s in seeds.splitlines() if s.strip()],
        }
        if params["seeds"]:   # be polite to real websites
            params.update(delay=0.25, max_per_domain=2)
        bench_id = jobs.start_benchmark(params)
        return RedirectResponse(f"/benchmark?id={bench_id}", status_code=303)

    @app.get("/race", response_class=HTMLResponse)
    def race_page(request: Request):
        return render(request, "race.html")

    @app.get("/graph", response_class=HTMLResponse)
    def graph_page(request: Request, job: Optional[int] = None):
        return render(request, "graph.html", job=job, stats=db.stats())

    @app.get("/insights", response_class=HTMLResponse)
    def insights_page(request: Request, job: Optional[int] = None):
        return render(request, "insights.html", data=insights.overview(db, job), stats=db.stats(),
                      job=job, jobs_list=db.list_jobs(30))

    @app.get("/about", response_class=HTMLResponse)
    def about(request: Request):
        from ..demosite import DEMO_SETTINGS, TOPICS
        names = [TOPICS[i % len(TOPICS)][0] + " Hub" for i in range(DEMO_SETTINGS["count"])]
        return render(request, "about.html", demo_names=names)

    # -------------------------------------------------------------- API
    @app.get("/api/jobs/{job_id}")
    def api_job(job_id: int):
        engine = jobs.engine(job_id)
        if engine is not None and engine.status in ("created", "running"):
            return JSONResponse(engine.snapshot())
        job = db.get_job(job_id)
        if not job:
            raise HTTPException(404, "job not found")
        s = job["summary"] or {}
        return JSONResponse({
            "job_id": job_id, "status": job["status"], "elapsed": job["elapsed"], "pages": job["pages"],
            "errors": job["errors"], "throughput": s.get("throughput", 0), "workers": s.get("worker_stats", []),
            "frontier": s.get("frontier", {}), "timeline": s.get("timeline", []), "recent": s.get("recent", []),
            "summary": s, "config": job["config"], "error": s.get("error"),
        })

    @app.get("/api/jobs/{job_id}/export")
    def api_export(job_id: int, format: str = "csv", text: bool = False):
        if not db.get_job(job_id):
            raise HTTPException(404, "job not found")
        fmt = "json" if format == "json" else "csv"
        body = insights.export_pages(db, fmt, job_id=job_id, with_text=text)
        return Response(body, media_type="application/json" if fmt == "json" else "text/csv",
                        headers={"Content-Disposition": f'attachment; filename="crawlx-job-{job_id}.{fmt}"'})

    @app.get("/api/export")
    def api_export_all(format: str = "csv", text: bool = False):
        fmt = "json" if format == "json" else "csv"
        return Response(insights.export_pages(db, fmt, with_text=text),
                        media_type="application/json" if fmt == "json" else "text/csv",
                        headers={"Content-Disposition": f'attachment; filename="crawlx-pages.{fmt}"'})

    @app.post("/api/race")
    def api_race(payload: dict):
        mode = payload.get("mode") if payload.get("mode") in ("threads", "processes") else "threads"
        strategy = payload.get("strategy") if payload.get("strategy") in STRATEGIES else "dynamic"
        return jobs.start_race(_int(payload.get("workers"), 8, 2, 32), _int(payload.get("pages"), 60, 10, 200),
                               strategy, mode)

    @app.get("/api/race/{race_id}")
    def api_race_status(race_id: int):
        race = jobs.race(race_id)
        if race is None:
            raise HTTPException(404, "race not found")
        return race.snapshot()

    @app.get("/api/graph")
    def api_graph(limit: int = 250, job: Optional[int] = None):
        return insights.link_graph(db, max(10, min(limit, 600)), job)

    @app.get("/api/insights")
    def api_insights(job: Optional[int] = None):
        return insights.overview(db, job)

    @app.get("/api/suggest")
    def api_suggest(q: str = ""):
        return insights.suggest(db, q)

    @app.post("/api/jobs/{job_id}/stop")
    def api_stop(job_id: int):
        engine = jobs.engine(job_id)
        if engine is None:
            raise HTTPException(404, "job is not running")
        engine.stop()
        return {"ok": True}

    @app.post("/api/crawl")
    def api_crawl(payload: dict):
        try:
            cfg = CrawlConfig.from_dict(payload).validate()
        except (TypeError, ValueError) as exc:
            raise HTTPException(400, str(exc))
        return {"job_id": jobs.start_crawl(cfg)}

    @app.get("/api/search")
    def api_search(q: str, page: int = 1, per_page: int = 10, site: str = ""):
        res = search(db, q, page=max(1, page), per_page=max(1, min(per_page, 100)), host=site or None)
        return {"query": res.query, "total": res.total, "page": res.page, "took_ms": round(res.took_ms, 2),
                "results": [r.__dict__ for r in res.results], "hosts": res.hosts}

    @app.get("/api/stats")
    def api_stats():
        return {**db.stats(), "running_jobs": jobs.running()}

    @app.get("/api/benchmarks/{bench_id}")
    def api_benchmark(bench_id: int):
        b = db.get_benchmark(bench_id)
        if not b:
            raise HTTPException(404, "benchmark not found")
        return {**b, "progress": jobs.bench_progress.get(bench_id)}

    @app.post("/api/reset")
    def api_reset():
        if SERVERLESS:
            raise HTTPException(403, "resetting the database is disabled on the hosted demo")
        if jobs.running():
            raise HTTPException(409, "stop running crawls first")
        db.clear()
        return {"ok": True}

    return app
