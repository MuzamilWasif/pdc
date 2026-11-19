from crawlx.config import CrawlConfig
from crawlx.metrics import amdahl, efficiency, estimate_serial_fraction, imbalance, karp_flatt, speedup
from crawlx.parser import parse_html
from crawlx.search import build_match
from crawlx.urls import fingerprint, host_of, normalize, partition_of, site_key

import pytest


class TestUrls:
    def test_normalize_resolves_and_cleans(self):
        assert normalize("../b?z=1&a=2#frag", "https://Example.COM:443/x/y") == "https://example.com/b?a=2&z=1"
        assert normalize("http://example.com") == "http://example.com/"
        assert normalize("http://example.com:8080/a") == "http://example.com:8080/a"
        assert normalize("/p?utm_source=x&id=3", "http://e.com/") == "http://e.com/p?id=3"

    @pytest.mark.parametrize("url", ["mailto:a@b.c", "javascript:void(0)", "ftp://x.com/", "", "http://e.com/pic.JPG"])
    def test_normalize_rejects(self, url):
        assert normalize(url, "http://e.com/") is None

    def test_partition_is_stable_and_in_range(self):
        for n in (1, 3, 8):
            p = partition_of("example.com", n)
            assert 0 <= p < n and p == partition_of("example.com", n)

    def test_site_key(self):
        assert site_key("www.example.com") == "example.com"
        assert site_key("blog.example.com") == "example.com"
        assert site_key("news.bbc.co.uk") == "bbc.co.uk"
        assert site_key("127.0.0.1:9001") == "127.0.0.1:9001"

    def test_fingerprint_and_host(self):
        assert fingerprint("http://a/") != fingerprint("http://b/")
        assert host_of("http://A.com:81/x") == "a.com:81"


class TestParser:
    HTML = """<html><head><title> My  Page </title><meta name="description" content="Desc here">
      <base href="http://site.com/dir/"></head><body><h1>Big</h1><h2>Small</h2><p>Hello <b>world</b></p>
      <p>second</p><script>var hidden=1</script><style>.x{}</style>
      <a href="page2">two</a><a href="page2#top">dup</a><a href="http://other.org/" rel="nofollow">nf</a>
      <a href="mailto:x@y.z">mail</a></body></html>"""

    def test_extracts_fields(self):
        p = parse_html(self.HTML, "http://ignored.com/")
        assert p.title == "My Page"
        assert p.description == "Desc here"
        assert p.headings == "Big | Small"
        assert "Hello world second" in p.text and "hidden" not in p.text
        assert p.links == [("http://site.com/dir/page2", "two")]

    def test_handles_garbage(self):
        assert parse_html("", "http://e.com/").title == ""
        assert parse_html("<<<not html", "http://e.com/").links == []


class TestMetrics:
    def test_formulas(self):
        assert speedup(10, 2.5) == 4
        assert efficiency(4, 8) == 0.5
        assert karp_flatt(4, 4) == pytest.approx(0.0)
        assert karp_flatt(2, 4) == pytest.approx(1 / 3)
        assert amdahl(0.0, 8) == pytest.approx(8)
        assert amdahl(1.0, 8) == pytest.approx(1)
        assert imbalance([10, 10, 10]) == 1.0
        assert imbalance([30, 0, 0]) == 3.0
        assert estimate_serial_fraction([(1, 1.0), (4, 2.0)]) == pytest.approx(1 / 3)


class TestQuery:
    def test_build_match(self):
        assert build_match("parallel computing") == '"parallel"* AND "computing"*'
        assert build_match('"exact phrase" go') == '"exact phrase" AND "go"'
        assert build_match("a OR b", any_term=True) == '"a" OR "b"'
        assert build_match("!!!") is None


def test_config_validation():
    with pytest.raises(ValueError):
        CrawlConfig().validate()
    with pytest.raises(ValueError):
        CrawlConfig(seeds=["http://x/"], mode="gpu").validate()
    cfg = CrawlConfig(seeds=["http://x/"], mode="sequential", workers=8).validate()
    assert cfg.workers == 1
    assert CrawlConfig.from_dict({"seeds": ["a"], "unknown": 1}).seeds == ["a"]
