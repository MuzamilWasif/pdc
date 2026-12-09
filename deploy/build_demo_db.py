"""Build deploy/crawlx-demo.db: the pre-crawled index the hosted (Vercel) demo starts from.

    python deploy/build_demo_db.py [benchmark.json]
"""

import glob
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from crawlx.config import CrawlConfig  # noqa: E402
from crawlx.demosite import DEMO_SETTINGS, DemoSites  # noqa: E402
from crawlx.engine import CrawlEngine  # noqa: E402
from crawlx.storage import Database  # noqa: E402

if __name__ == "__main__":
    out = os.path.join(ROOT, "deploy", "crawlx-demo.db")
    for suffix in ("", "-wal", "-shm"):
        if os.path.exists(out + suffix):
            os.remove(out + suffix)
    db = Database(out)
    # the same sites and fixed ports as the web app and `crawlx crawl --demo`
    with DemoSites(**DEMO_SETTINGS) as sites:
        assert sites.urls[0].endswith(f":{DEMO_SETTINGS['base_port']}/"), "demo ports are taken: stop CrawlX first"
        for mode, strategy, workers in (("sequential", "static", 1), ("threads", "static", 8),
                                        ("threads", "dynamic", 8), ("processes", "dynamic", 4)):
            cfg = CrawlConfig(seeds=sites.urls, mode=mode, strategy=strategy, workers=workers,
                              max_pages=200 if mode == "sequential" else 820, max_depth=8,
                              delay=0, max_per_domain=4)
            s = CrawlEngine(cfg, db).run()
            print(f"{mode}/{strategy} x{workers}: {s['pages']} pages in {s['elapsed']:.2f}s")
    files = sys.argv[1:] or sorted(glob.glob(os.path.join(ROOT, "docs", "results", "benchmark*.json")))[-1:]
    for f in files:
        result = json.load(open(f))
        bid = db.create_benchmark(result["params"])
        db.update_benchmark(bid, "finished", result)
        print("added benchmark", f)
    with db.session() as c:
        c.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        c.execute("INSERT INTO pages_fts(pages_fts) VALUES('optimize')")
    with db.session() as c:
        c.execute("PRAGMA journal_mode=DELETE")
    c = db.connect(); c.execute("VACUUM"); c.close()
    print(db.stats(), f"{os.path.getsize(out) / 1e6:.1f} MB")
