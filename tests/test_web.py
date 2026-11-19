import time

from fastapi.testclient import TestClient

from crawlx.benchmark import format_table, run_benchmark
from crawlx.web.app import create_app


def wait_for(client, job_id, timeout=30):
    end = time.time() + timeout
    while time.time() < end:
        data = client.get(f"/api/jobs/{job_id}").json()
        if data["status"] not in ("running", "created"):
            return data
        time.sleep(0.2)
    raise AssertionError("job did not finish")


def test_web_flow(tmp_path, sites):
    client = TestClient(create_app(str(tmp_path / "web.db")))
    assert client.get("/").status_code == 200
    r = client.post("/crawl", data={"seeds": "\n".join(sites.urls), "mode": "threads", "workers": "3",
                                    "strategy": "dynamic", "max_pages": "40", "max_depth": "3", "delay": "0",
                                    "max_per_domain": "3", "same_domain": "1", "respect_robots": "1"},
                    follow_redirects=False)
    assert r.status_code == 303 and r.headers["location"] == "/jobs/1"
    data = wait_for(client, 1)
    assert data["status"] == "finished" and data["pages"] == 40
    assert client.get("/jobs/1").status_code == 200

    r = client.get("/search", params={"q": "article"})
    assert r.status_code == 200 and "cached copy" in r.text
    api = client.get("/api/search", params={"q": "article", "per_page": 5}).json()
    assert api["total"] > 0 and len(api["results"]) == 5
    page_id = api["results"][0]["id"]
    assert client.get(f"/pages/{page_id}").status_code == 200
    assert client.get("/pages/999999").status_code == 404
    assert client.get("/api/stats").json()["pages"] == 40
    for path in ("/benchmark", "/about"):
        assert client.get(path).status_code == 200

    r = client.post("/api/crawl", json={"seeds": [sites.urls[0]], "max_pages": 5, "delay": 0})
    assert wait_for(client, r.json()["job_id"])["pages"] == 5
    assert client.post("/api/crawl", json={"seeds": []}).status_code == 400


def test_benchmark_produces_metrics():
    result = run_benchmark(workers=[1, 2, 4], strategies=["static", "dynamic"], max_pages=40,
                           demo_sites=4, demo_pages=30, latency_ms=20)
    assert result["baseline"]["pages"] == 40
    assert len(result["runs"]) == 6
    by = {(r["strategy"], r["workers"]): r for r in result["runs"]}
    assert by[("dynamic", 4)]["speedup"] > 1.5          # I/O-bound crawling must scale
    # static partitioning can only be as balanced as the hash of the hosts allows
    assert by[("dynamic", 4)]["imbalance_pages"] <= by[("static", 4)]["imbalance_pages"] + 0.25
    assert set(result["series"]) == {"threads/static", "threads/dynamic"}
    assert "speedup" in format_table(result)


def test_v2_features(tmp_path, sites):
    client = TestClient(create_app(str(tmp_path / "v2.db")))
    r = client.post("/api/crawl", json={"seeds": sites.urls, "max_pages": 60, "max_depth": 4, "delay": 0,
                                        "max_per_domain": 4, "workers": 4})
    job = r.json()["job_id"]
    assert wait_for(client, job)["status"] == "finished"

    for path in ("/race", "/graph", "/insights", f"/insights?job={job}", f"/graph?job={job}"):
        assert client.get(path).status_code == 200, path

    g = client.get("/api/graph", params={"limit": 50}).json()
    assert 0 < len(g["nodes"]) <= 50 and g["edges"] and g["hosts"]
    ids = {n["id"] for n in g["nodes"]}
    assert all(a in ids and b in ids for a, b in g["edges"])

    ins = client.get("/api/insights").json()
    assert sum(h["pages"] for h in ins["hosts"]) == 60
    assert ins["keywords"] and ins["status"] and ins["depth"] and ins["top_pages"]

    sugg = client.get("/api/suggest", params={"q": "artic"}).json()
    assert sugg and all("text" in s for s in sugg)
    assert client.get("/api/suggest", params={"q": "a"}).json() == []

    csv_text = client.get(f"/api/jobs/{job}/export", params={"format": "csv"}).text
    assert csv_text.startswith("id,url") and len(csv_text.splitlines()) == 61
    data = client.get(f"/api/jobs/{job}/export", params={"format": "json", "text": True}).json()
    assert len(data) == 60 and "text" in data[0]

    page_id = client.get("/api/search", params={"q": "article"}).json()["results"][0]["id"]
    assert "Related pages" in client.get(f"/pages/{page_id}").text

    r = client.post("/crawl", data={"seeds": "", "mode": "threads"}, follow_redirects=False)
    assert r.status_code == 303 and r.headers["location"].startswith("/?error=")


def test_did_you_mean(tmp_path, sites):
    from crawlx.config import CrawlConfig
    from crawlx.engine import CrawlEngine
    from crawlx.insights import did_you_mean
    from crawlx.storage import Database

    db = Database(str(tmp_path / "d.db"))
    CrawlEngine(CrawlConfig(seeds=sites.urls, max_pages=40, delay=0, max_per_domain=4), db).run()
    assert did_you_mean(db, "paralel computng") == "parallel computing"
    assert did_you_mean(db, "parallel") is None


def test_race_reports_speedup():
    from crawlx.race import Race

    race = Race(workers=6, pages=30, latency_ms=30).start()
    race.wait(timeout=60)
    s = race.snapshot()
    assert s["done"]
    assert s["racers"]["sequential"]["pages"] == s["racers"]["parallel"]["pages"] == 30
    assert s["speedup"] > 2
    assert s["racers"]["parallel"]["timeline"][-1]["pages"] == 30
