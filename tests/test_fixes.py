"""Tests for demo-site naming and fixed ports, the site: filter, private-address blocking and the About page."""

from fastapi.testclient import TestClient

from crawlx.config import CrawlConfig
from crawlx.demosite import DEMO_BASE_PORT, DemoSites, demo_site_name
from crawlx.engine import CrawlEngine
from crawlx.fetcher import Fetcher, is_private_target
from crawlx.frontier import Frontier
from crawlx.insights import site_name, site_names
from crawlx.search import search
from crawlx.web.app import create_app


def test_demo_site_names():
    assert demo_site_name(f"127.0.0.1:{DEMO_BASE_PORT}") == "Parallel Computing Hub"
    assert demo_site_name(f"127.0.0.1:{DEMO_BASE_PORT + 1}") == "Distributed Systems Hub"
    assert demo_site_name("127.0.0.1:9999") is None
    assert demo_site_name("example.com") is None


def test_demo_sites_use_fixed_ports_and_fall_back_when_taken():
    first = DemoSites(count=2, pages=3, latency_ms=0, jitter_ms=0, base_port=8191).start()
    try:
        assert first.urls == ["http://127.0.0.1:8191/", "http://127.0.0.1:8192/"]
        second = DemoSites(count=2, pages=3, latency_ms=0, jitter_ms=0, base_port=8191).start()
        try:   # ports are taken: it must still start, on free ports
            assert second.urls != first.urls and len(second.urls) == 2
        finally:
            second.stop()
    finally:
        first.stop()


def test_site_names_use_home_page_title(db, sites):
    CrawlEngine(CrawlConfig(seeds=sites.urls[:2], workers=2, max_pages=6, delay=0, max_per_domain=4), db).run()
    host = sites.urls[0].split("/")[2]
    assert site_names(db)[host] == "Parallel Computing Hub"    # from "<topic> Hub - home"
    assert site_name(db, "unknown.example") == "unknown.example"


def test_site_filter_matches_whole_host_only(db, sites):
    CrawlEngine(CrawlConfig(seeds=sites.urls, workers=4, max_pages=40, delay=0, max_per_domain=4), db).run()
    host = sites.urls[1].split("/")[2]
    res = search(db, "", host=host)
    assert res.total > 0 and {r.host for r in res.results} == {host}
    assert search(db, "", host=host[:-1]).total == 0           # a prefix of a host is not that host
    assert search(db, "article site:127.0.0.1").total > 0     # host without port matches any port
    assert search(db, "", host="27.0.0.1").total == 0          # substring is not enough


def test_add_seeds_accepts_a_generator():
    f = Frontier(CrawlConfig(seeds=["http://a.example/"]))
    assert f.add_seeds(u for u in ["http://a.example/", "http://b.example/"]) == 2


def test_private_addresses_are_blocked_when_asked(sites):
    assert is_private_target("http://127.0.0.1:9/")
    assert is_private_target("http://169.254.169.254/latest/meta-data/")
    assert is_private_target("http://10.0.0.1/")
    assert not is_private_target(f"http://127.0.0.1:{DEMO_BASE_PORT}/")       # built-in demo sites stay allowed
    fetcher = Fetcher(CrawlConfig(seeds=["x"], block_private=True, respect_robots=False))
    try:
        res = fetcher.fetch(sites.urls[0])        # test demo sites use random ports -> private
        assert res.error and "private" in res.error
    finally:
        fetcher.close()
    fetcher = Fetcher(CrawlConfig(seeds=["x"], respect_robots=False))
    try:
        assert fetcher.fetch(sites.urls[0]).error is None       # off by default (local use)
    finally:
        fetcher.close()


def test_about_page_explains_the_data(tmp_path, monkeypatch):
    monkeypatch.setenv("CRAWLX_NO_DEMO", "1")
    client = TestClient(create_app(str(tmp_path / "about.db")))
    html = client.get("/about").text
    for text in ("Where the data comes from", "Databases Hub", "127.0.0.1:8101", "crawlx-demo.db", "Glossary"):
        assert text in html
