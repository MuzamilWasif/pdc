"""Command line interface:  python -m crawlx <command> ..."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time

from . import __version__
from .config import MODES, STRATEGIES, CrawlConfig


def _db(args):
    from .storage import Database
    return Database(args.db)


def cmd_crawl(args) -> int:
    from .engine import run_crawl

    demo = None
    seeds = list(args.urls)
    if args.demo:
        from .demosite import DEMO_SETTINGS, DemoSites
        # same fixed ports as the web app, so the same pages are updated instead of duplicated
        demo = DemoSites(**{**DEMO_SETTINGS, "count": args.demo_sites, "pages": args.demo_pages,
                            "latency_ms": args.latency}).start()
        seeds += demo.urls
        print("Demo sites:", ", ".join(demo.urls))
    if not seeds:
        print("error: give at least one URL or --demo", file=sys.stderr)
        return 2
    cfg = CrawlConfig(seeds=seeds, mode=args.mode, workers=args.workers, strategy=args.strategy,
                      max_pages=args.max_pages, max_depth=args.depth, same_domain=not args.any_domain,
                      delay=args.delay, max_per_domain=args.per_domain, respect_robots=not args.ignore_robots,
                      timeout=args.timeout)

    def progress(s: dict) -> None:
        f = s["frontier"]
        print(f"\r[{s['elapsed']:7.1f}s] pages {s['pages']:>6} | errors {s['errors']:>4} | "
              f"{s['throughput']:6.1f} p/s | queued {f['queued']:>6} | in flight {f['in_flight']:>3} ",
              end="", flush=True)

    try:
        summary = run_crawl(cfg, _db(args), progress=None if args.quiet else progress)
    finally:
        if demo:
            demo.stop()
    print()
    if args.json:
        print(json.dumps({k: v for k, v in summary.items() if k != "timeline"}, indent=2))
        return 0 if summary["status"] != "failed" else 1
    print(f"Status      : {summary['status']}")
    print(f"Mode        : {summary['mode']} x{summary['workers']} ({summary['strategy']} load balancing)")
    print(f"Pages       : {summary['pages']} ({summary['ok']} ok, {summary['errors']} errors)")
    print(f"Time        : {summary['elapsed']:.2f}s  ->  {summary['throughput']:.2f} pages/s")
    print(f"Utilisation : {summary['utilization']*100:.1f}%   imbalance {summary['imbalance_pages']:.2f}   "
          f"steals {summary['steals']}")
    print("\nworker  pages  errors  busy(s)  steals")
    for w in summary["worker_stats"]:
        print(f"{w['worker_id']:>6} {w['pages']:>6} {w['errors']:>7} {w['busy_s']:>8.2f} {w['steals']:>7}")
    if summary.get("error"):
        print("\nERROR:", summary["error"], file=sys.stderr)
        return 1
    return 0


def cmd_search(args) -> int:
    from .search import search

    res = search(_db(args), " ".join(args.query), page=args.page, per_page=args.limit, host=args.site)
    print(f'{res.total} results for "{res.query}" ({res.took_ms:.1f} ms, matched {res.mode})\n')
    for i, r in enumerate(res.results, start=(res.page - 1) * res.per_page + 1):
        snippet = r.snippet_html.replace("<mark>", "\033[1m").replace("</mark>", "\033[0m")
        print(f"{i:>3}. {r.title}\n     {r.url}\n     {snippet[:240]}\n     score {r.score:.2f} "
              f"(bm25 {r.bm25:.2f}, pagerank {r.pagerank:.5f})\n")
    return 0


def cmd_stats(args) -> int:
    db = _db(args)
    print(json.dumps(db.stats(), indent=2))
    for j in db.list_jobs(10):
        print(f"job {j['id']:>4}  {j['status']:<9} {j['mode']:<10} x{j['workers']:<3} {j['strategy']:<8} "
              f"{j['pages']:>6} pages  {j['elapsed']:>8.2f}s")
    return 0


def cmd_benchmark(args) -> int:
    from .benchmark import format_table, run_benchmark, save_charts

    def progress(stage: str, info: dict) -> None:
        print(f"  running {info.get('mode')}/{info.get('strategy', '-')} with {info['workers']} worker(s)...",
              flush=True)

    result = run_benchmark(args.urls or None, progress=progress, workers=args.workers, modes=args.modes,
                           strategies=args.strategies, max_pages=args.max_pages, repeats=args.repeats,
                           latency_ms=args.latency, skew=args.skew, delay=args.delay,
                           max_per_domain=args.per_domain)
    print()
    print(format_table(result))
    os.makedirs(args.out, exist_ok=True)
    stamp = time.strftime("%Y%m%d-%H%M%S")
    path = os.path.join(args.out, f"benchmark-{stamp}.json")
    with open(path, "w") as fh:
        json.dump(result, fh, indent=2)
    print(f"\nSaved {path}")
    try:
        for f in save_charts(result, os.path.join(args.out, f"charts-{stamp}")):
            print("Chart", f)
    except ImportError:
        print("(install matplotlib for PNG charts)")
    if args.db:
        db = _db(args)
        bid = db.create_benchmark(result["params"])
        db.update_benchmark(bid, "finished", result)
        print(f"Stored as benchmark #{bid} (visible in the web dashboard)")
    return 0


def cmd_serve(args) -> int:
    import uvicorn
    from .web.app import create_app

    app = create_app(args.db)
    print(f"CrawlX running at http://{args.host}:{args.port}")
    uvicorn.run(app, host=args.host, port=args.port, log_level="warning")
    return 0


def cmd_demo(args) -> int:
    from .demosite import DemoSites

    sites = DemoSites(count=args.sites, pages=args.pages, latency_ms=args.latency,
                      base_port=args.port).start()
    print("Demo sites running (Ctrl+C to stop):")
    for u in sites.urls:
        print("  ", u)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        sites.stop()
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="crawlx", description="CrawlX - parallel web crawler & search engine")
    p.add_argument("--version", action="version", version=f"crawlx {__version__}")
    p.add_argument("--db", default=os.environ.get("CRAWLX_DB", "crawlx.db"), help="SQLite database file")
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="command", required=True)

    c = sub.add_parser("crawl", help="crawl websites in parallel")
    c.add_argument("urls", nargs="*", help="seed URLs")
    c.add_argument("-w", "--workers", type=int, default=4)
    c.add_argument("-m", "--mode", choices=MODES, default="threads")
    c.add_argument("-s", "--strategy", choices=STRATEGIES, default="dynamic")
    c.add_argument("-n", "--max-pages", type=int, default=200)
    c.add_argument("-d", "--depth", type=int, default=3)
    c.add_argument("--delay", type=float, default=0.25, help="seconds between requests to one host")
    c.add_argument("--per-domain", type=int, default=2, help="max parallel requests per host")
    c.add_argument("--timeout", type=float, default=10.0)
    c.add_argument("--any-domain", action="store_true", help="follow links to other websites too")
    c.add_argument("--ignore-robots", action="store_true")
    c.add_argument("--demo", action="store_true", help="also crawl the built-in local demo sites")
    c.add_argument("--demo-sites", type=int, default=10)
    c.add_argument("--demo-pages", type=int, default=100)
    c.add_argument("--latency", type=float, default=60.0, help="demo-site latency in ms")
    c.add_argument("-q", "--quiet", action="store_true")
    c.add_argument("--json", action="store_true", help="print the summary as JSON")
    c.set_defaults(func=cmd_crawl)

    s = sub.add_parser("search", help="search the crawled pages")
    s.add_argument("query", nargs="+")
    s.add_argument("--site", help="restrict to a host")
    s.add_argument("--limit", type=int, default=10)
    s.add_argument("--page", type=int, default=1)
    s.set_defaults(func=cmd_search)

    b = sub.add_parser("benchmark", help="measure speedup / efficiency / load balance")
    b.add_argument("urls", nargs="*", help="seed URLs (default: local demo sites)")
    b.add_argument("-w", "--workers", type=int, nargs="+", default=[1, 2, 4, 8, 16])
    b.add_argument("--modes", nargs="+", choices=["threads", "processes"], default=["threads"])
    b.add_argument("--strategies", nargs="+", choices=STRATEGIES, default=["static", "dynamic"])
    b.add_argument("-n", "--max-pages", type=int, default=240)
    b.add_argument("--repeats", type=int, default=1)
    b.add_argument("--latency", type=float, default=60.0)
    b.add_argument("--skew", type=float, default=3.0, help="demo site 0 is this many times bigger")
    b.add_argument("--delay", type=float, default=0.0)
    b.add_argument("--per-domain", type=int, default=8)
    b.add_argument("--out", default="results")
    b.set_defaults(func=cmd_benchmark)

    sv = sub.add_parser("serve", help="start the web application")
    sv.add_argument("--host", default="127.0.0.1")
    sv.add_argument("--port", type=int, default=8000)
    sv.set_defaults(func=cmd_serve)

    st = sub.add_parser("stats", help="show database statistics and recent jobs")
    st.set_defaults(func=cmd_stats)

    d = sub.add_parser("demo-sites", help="run the local demo websites")
    d.add_argument("--sites", type=int, default=10)
    d.add_argument("--pages", type=int, default=100)
    d.add_argument("--latency", type=float, default=60.0)
    d.add_argument("--port", type=int, default=8101, help="first port (sites use consecutive ports)")
    d.set_defaults(func=cmd_demo)
    return p


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.WARNING,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
