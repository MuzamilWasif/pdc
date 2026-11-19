"""Performance analysis: run the same crawl with different worker counts,
execution modes and load-balancing strategies, then compute speedup,
efficiency, the Karp-Flatt serial fraction and load imbalance.
"""

from __future__ import annotations

import os
import shutil
import statistics
import tempfile
import time
from typing import Callable, Dict, List, Optional, Sequence

from .config import CrawlConfig
from .demosite import DemoSites
from .engine import CrawlEngine
from .metrics import amdahl, efficiency, estimate_serial_fraction, karp_flatt, speedup
from .storage import Database

DEFAULTS = dict(
    workers=[1, 2, 4, 8, 16], modes=["threads"], strategies=["static", "dynamic"],
    max_pages=240, max_depth=6, repeats=1, delay=0.0, max_per_domain=8,
    demo_sites=6, demo_pages=150, latency_ms=60.0, jitter_ms=15.0, skew=3.0,
)


def _one_run(seeds: List[str], mode: str, strategy: str, workers: int, params: dict) -> dict:
    tmp = tempfile.mkdtemp(prefix="crawlx-bench-")
    try:
        db = Database(os.path.join(tmp, "bench.db"))       # include real storage cost
        cfg = CrawlConfig(seeds=list(seeds), mode=mode, strategy=strategy, workers=workers,
                          max_pages=params["max_pages"], max_depth=params["max_depth"],
                          delay=params["delay"], max_per_domain=params["max_per_domain"],
                          respect_robots=True, timeout=15)
        s = CrawlEngine(cfg, db, compute_rank=False).run()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return {k: s[k] for k in ("pages", "errors", "elapsed", "startup_s", "throughput", "utilization",
                              "imbalance_pages", "imbalance_busy", "steals", "avg_fetch_ms", "status")}


def run_benchmark(seeds: Optional[Sequence[str]] = None,
                  progress: Optional[Callable[[str, dict], None]] = None, **overrides) -> dict:
    params = {**DEFAULTS, **{k: v for k, v in overrides.items() if v is not None}}
    params["workers"] = sorted({int(w) for w in params["workers"] if int(w) >= 1})
    demo: Optional[DemoSites] = None
    if not seeds:
        demo = DemoSites(count=params["demo_sites"], pages=params["demo_pages"], latency_ms=params["latency_ms"],
                         jitter_ms=params["jitter_ms"], skew=params["skew"]).start()
        seeds = demo.urls
        params["target"] = f"{params['demo_sites']} local demo sites, {params['latency_ms']:.0f} ms latency, skew x{params['skew']}"
    else:
        params["target"] = ", ".join(seeds)
    params["seeds"] = list(seeds)
    started = time.time()

    def measure(mode: str, strategy: str, workers: int) -> dict:
        runs = [_one_run(seeds, mode, strategy, workers, params) for _ in range(int(params["repeats"]))]
        best = dict(runs[0])
        best["elapsed"] = statistics.median(r["elapsed"] for r in runs)
        best["throughput"] = round(best["pages"] / best["elapsed"], 3) if best["elapsed"] else 0.0
        best.update(mode=mode, strategy=strategy, workers=workers, repeats=len(runs))
        return best

    try:
        if progress:
            progress("baseline", {"mode": "sequential", "workers": 1})
        baseline = measure("sequential", "static", 1)
        t1 = baseline["elapsed"]
        baseline.update(speedup=1.0, efficiency=1.0, karp_flatt=None)
        rows: List[dict] = []
        series: Dict[str, dict] = {}
        for mode in params["modes"]:
            for strategy in params["strategies"]:
                key = f"{mode}/{strategy}"
                for p in params["workers"]:
                    if progress:
                        progress("run", {"mode": mode, "strategy": strategy, "workers": p})
                    r = measure(mode, strategy, p)
                    s = speedup(t1, r["elapsed"])
                    r.update(series=key, speedup=round(s, 3), efficiency=round(efficiency(s, p), 3),
                             karp_flatt=None if karp_flatt(s, p) is None else round(karp_flatt(s, p), 4))
                    rows.append(r)
                pts = [(r["workers"], r["speedup"]) for r in rows if r["series"] == key]
                f = estimate_serial_fraction(pts)
                series[key] = {
                    "serial_fraction": None if f is None else round(f, 4),
                    "amdahl": [{"workers": p, "speedup": round(amdahl(f, p), 3)} for p in params["workers"]]
                    if f is not None else [],
                    "max_speedup": max((s for _, s in pts), default=0),
                    "limit": None if not f else round(1 / f, 2),
                }
        best = max(rows, key=lambda r: r["throughput"]) if rows else baseline
        return {"params": params, "baseline": baseline, "runs": rows, "series": series,
                "best": best, "duration_s": round(time.time() - started, 2)}
    finally:
        if demo is not None:
            demo.stop()


def save_charts(result: dict, out_dir: str) -> List[str]:
    """Write PNG charts (speedup, efficiency, throughput, imbalance) with matplotlib."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    os.makedirs(out_dir, exist_ok=True)
    runs = result["runs"]
    keys = list(dict.fromkeys(r["series"] for r in runs))
    workers = sorted({r["workers"] for r in runs})
    files = []

    def plot(metric: str, ylabel: str, fname: str, ideal=None):
        fig, ax = plt.subplots(figsize=(6.4, 4.2), dpi=120)
        for k in keys:
            pts = [r for r in runs if r["series"] == k]
            ax.plot([r["workers"] for r in pts], [r[metric] for r in pts], marker="o", label=k)
        if ideal == "linear":
            ax.plot(workers, workers, "k--", lw=1, label="ideal (linear)")
            for k in keys:
                am = result["series"][k]["amdahl"]
                if am:
                    ax.plot([a["workers"] for a in am], [a["speedup"] for a in am], ":", lw=1,
                            label=f"Amdahl fit {k} (f={result['series'][k]['serial_fraction']})")
        elif ideal == "one":
            ax.axhline(1.0, color="k", ls="--", lw=1)
        ax.set_xscale("log", base=2)
        ax.set_xticks(workers)
        ax.set_xticklabels([str(w) for w in workers])
        ax.set_xlabel("workers (p)")
        ax.set_ylabel(ylabel)
        ax.grid(alpha=0.3)
        ax.legend(fontsize=7)
        fig.tight_layout()
        path = os.path.join(out_dir, fname)
        fig.savefig(path)
        plt.close(fig)
        files.append(path)

    plot("speedup", "speedup S(p) = T(1)/T(p)", "speedup.png", ideal="linear")
    plot("efficiency", "efficiency E(p) = S(p)/p", "efficiency.png", ideal="one")
    plot("throughput", "pages / second", "throughput.png")
    plot("imbalance_pages", "load imbalance (max/mean pages)", "imbalance.png", ideal="one")
    return files


def format_table(result: dict) -> str:
    b = result["baseline"]
    lines = [f"Target: {result['params']['target']}",
             f"Baseline (sequential): {b['pages']} pages in {b['elapsed']:.2f}s = {b['throughput']:.1f} pages/s",
             "",
             f"{'series':<20}{'p':>4}{'time(s)':>10}{'pages/s':>10}{'speedup':>9}{'effic.':>8}"
             f"{'K-F e':>8}{'imbal.':>8}{'steals':>8}"]
    for r in result["runs"]:
        kf = "-" if r["karp_flatt"] is None else f"{r['karp_flatt']:.3f}"
        lines.append(f"{r['series']:<20}{r['workers']:>4}{r['elapsed']:>10.2f}{r['throughput']:>10.1f}"
                     f"{r['speedup']:>9.2f}{r['efficiency']:>8.2f}{kf:>8}{r['imbalance_pages']:>8.2f}{r['steals']:>8}")
    lines.append("")
    for k, s in result["series"].items():
        if s["serial_fraction"] is not None:
            lines.append(f"{k}: estimated serial fraction f = {s['serial_fraction']:.3f} "
                         f"-> Amdahl limit S(inf) = {s['limit'] if s['limit'] else 'unbounded'}")
    return "\n".join(lines)
