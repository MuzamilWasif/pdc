"""Race mode: a sequential crawler and a parallel crawler start at the same
moment on identical demo websites.  The UI shows both progress bars, so the
speedup is visible as it happens."""

from __future__ import annotations

import itertools
import threading
import time
from typing import Dict, Optional

from .config import CrawlConfig
from .demosite import DemoSites
from .engine import CrawlEngine

_ids = itertools.count(1)


class Race:
    def __init__(self, workers: int = 8, pages: int = 60, strategy: str = "dynamic", mode: str = "threads",
                 latency_ms: float = 80.0):
        self.id = next(_ids)
        self.params = {"workers": workers, "pages": pages, "strategy": strategy, "mode": mode,
                       "latency_ms": latency_ms}
        # Two identical but separate sets of sites, so the racers do not slow each other down.
        self.sites = [DemoSites(count=6, pages=120, latency_ms=latency_ms, jitter_ms=latency_ms / 5).start()
                      for _ in range(2)]
        common = dict(max_pages=pages, max_depth=8, delay=0.0, max_per_domain=4, respect_robots=True)
        self.engines = {
            "sequential": CrawlEngine(CrawlConfig(seeds=self.sites[0].urls, mode="sequential", workers=1,
                                                  **common), db=None, compute_rank=False),
            "parallel": CrawlEngine(CrawlConfig(seeds=self.sites[1].urls, mode=mode, workers=workers,
                                                strategy=strategy, **common), db=None, compute_rank=False),
        }
        self.finished_at: Dict[str, float] = {}
        self.started = 0.0
        self._threads = []

    def start(self) -> "Race":
        self.started = time.perf_counter()
        for name, engine in self.engines.items():
            t = threading.Thread(target=self._run, args=(name, engine), daemon=True)
            t.start()
            self._threads.append(t)
        return self

    def _run(self, name: str, engine: CrawlEngine) -> None:
        try:
            engine.run()
        finally:
            self.finished_at[name] = time.perf_counter() - self.started
            if len(self.finished_at) == 2:
                for s in self.sites:
                    s.stop()

    def wait(self, timeout: Optional[float] = None) -> None:
        for t in self._threads:
            t.join(timeout)

    @property
    def done(self) -> bool:
        return len(self.finished_at) == 2

    def snapshot(self) -> dict:
        out = {"id": self.id, "params": self.params, "done": self.done, "racers": {}}
        for name, e in self.engines.items():
            s = e.snapshot()
            out["racers"][name] = {
                "status": s["status"], "pages": s["pages"], "elapsed": s["elapsed"],
                "throughput": s["throughput"], "workers": len(s["workers"]),
                "active": sum(1 for a in s["active"] if a),
                "timeline": s["timeline"] + ([{"t": round(self.finished_at[name], 3), "pages": s["pages"]}]
                                             if name in self.finished_at else []),
                "finished_at": self.finished_at.get(name),
            }
        seq, par = out["racers"]["sequential"], out["racers"]["parallel"]
        if seq["finished_at"] and par["finished_at"]:
            out["speedup"] = round(seq["finished_at"] / par["finished_at"], 2)
        elif par["throughput"] and seq["throughput"]:
            # live estimate while running: ratio of throughputs (pages per second)
            out["speedup"] = round(par["throughput"] / seq["throughput"], 2)
        else:
            out["speedup"] = None
        return out
