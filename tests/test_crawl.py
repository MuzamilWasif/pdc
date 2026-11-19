"""End-to-end crawls against the local demo websites."""

import pytest

from crawlx.config import CrawlConfig
from crawlx.engine import CrawlEngine
from crawlx.search import search


def crawl(sites, db, **kw):
    cfg = dict(seeds=sites.urls, max_pages=60, max_depth=4, delay=0.0, max_per_domain=4, workers=4)
    cfg.update(kw)
    return CrawlEngine(CrawlConfig(**cfg), db).run()


@pytest.mark.parametrize("mode,strategy", [("sequential", "static"), ("threads", "static"),
                                           ("threads", "dynamic"), ("processes", "dynamic")])
def test_every_mode_crawls_and_stores(sites, db, mode, strategy):
    s = crawl(sites, db, mode=mode, strategy=strategy)
    assert s["status"] == "finished", s.get("error")
    assert s["pages"] == 60
    assert s["storage"]["written"] == 60
    assert sum(w["pages"] for w in s["worker_stats"]) == 60
    stats = db.stats()
    assert stats["pages"] == 60 and stats["ok"] >= 50 and stats["links"] > 100
    job = db.get_job(1)
    assert job["status"] == "finished" and job["pages"] == 60


def test_robots_txt_is_respected(sites, db):
    crawl(sites, db, max_pages=400, max_depth=10, workers=8)
    with db.session() as c:
        private = c.execute("SELECT error FROM pages WHERE url LIKE '%/private/%'").fetchall()
        missing = c.execute("SELECT status FROM pages WHERE url LIKE '%/missing/%'").fetchall()
    assert private and all(r["error"] == "blocked by robots.txt" for r in private)
    assert missing and all(r["status"] == 404 for r in missing)


def test_crawl_finishes_when_site_exhausted(sites, db):
    s = crawl(sites, db, seeds=[sites.urls[0]], max_pages=10_000, max_depth=50, workers=6)
    assert s["status"] == "finished"
    assert 40 <= s["ok"] <= 41                      # 40 articles + home page
    assert s["frontier"]["queued"] == 0


def test_stop_is_graceful(sites, db):
    import threading
    engine = CrawlEngine(CrawlConfig(seeds=sites.urls, max_pages=5000, max_depth=50, delay=0.2,
                                     max_per_domain=1, workers=2), db)
    threading.Timer(0.5, engine.stop).start()
    s = engine.run()
    assert s["status"] == "stopped" and s["pages"] < 100


def test_search_and_pagerank(sites, db):
    crawl(sites, db, max_pages=120, workers=6)
    res = search(db, "consensus raft")
    assert res.total > 0
    assert all("Distributed Systems" in r.title for r in res.results)
    assert "<mark>" in res.results[0].snippet_html
    assert res.results == sorted(res.results, key=lambda r: r.score, reverse=True)
    with db.session() as c:
        total = c.execute("SELECT SUM(pagerank) FROM pages WHERE error IS NULL").fetchone()[0]
    assert total == pytest.approx(1.0, abs=1e-6)
    host = res.results[0].host
    browse = search(db, f"site:{host}")
    assert browse.mode == "browse" and browse.total > 0
    assert search(db, "zzzznotaword").total == 0


def test_unreachable_seed_is_an_error_not_a_crash(db):
    s = CrawlEngine(CrawlConfig(seeds=["http://127.0.0.1:1/"], timeout=2, workers=2), db).run()
    assert s["status"] == "finished" and s["errors"] == 1
