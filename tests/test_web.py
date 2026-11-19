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
