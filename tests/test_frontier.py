import threading
import time

from crawlx.config import CrawlConfig
from crawlx.frontier import Frontier
from crawlx.urls import partition_of


def make(**kw):
    base = dict(seeds=["http://a.com/"], workers=2, max_pages=1000, max_depth=5, delay=0.0,
                max_per_domain=100, same_domain=False)
    base.update(kw)
    return Frontier(CrawlConfig(**base))


def test_deduplication():
    f = make()
    assert f.add_seeds(["http://a.com/"]) == 1
    assert f.add_links(["http://a.com/", "http://a.com/x", "http://a.com/x"], 1, None) == 1
    assert f.duplicates == 2
    assert f.size == 2


def test_hash_partitioning_by_host():
    f = make(workers=4)
    f.add_seeds([f"http://h{i}.com/" for i in range(20)])
    for pid, part in enumerate(f.partitions):
        for host in part.hosts:
            assert partition_of(host, 4) == pid


def test_static_never_steals_dynamic_steals():
    hosts = [f"http://h{i}.com/" for i in range(30)]
    owner_of_all = partition_of("h0.com", 2)
    for strategy, expect_steal in (("static", False), ("dynamic", True)):
        f = make(strategy=strategy)
        f.add_seeds([h for h in hosts if partition_of(h[7:-1], 2) == owner_of_all])
        idle = 1 - owner_of_all
        task = f.pop(idle, block=False)
        assert (task is not None) == expect_steal
        if task:
            assert task.stolen and f.steals[idle] == 1


def test_depth_and_scope_filters():
    f = make(max_depth=1, same_domain=True)
    f.add_seeds(["http://www.a.com/"])
    assert f.add_links(["http://a.com/ok", "http://blog.a.com/ok"], 1, None) == 2
    assert f.add_links(["http://other.com/"], 1, None) == 0 and f.dropped_scope == 1
    assert f.add_links(["http://a.com/deep"], 2, None) == 0 and f.dropped_depth == 1


def test_backpressure_limit():
    f = make(frontier_max=3)
    f.add_seeds([f"http://a.com/{i}" for i in range(10)])
    assert f.size == 3 and f.dropped_full == 7


def test_max_pages_and_termination():
    f = make(workers=1, max_pages=2)
    f.add_seeds([f"http://a.com/{i}" for i in range(5)])
    t1, t2 = f.pop(0), f.pop(0)
    assert f.pop(0, block=False) is None          # budget used
    assert not f.finished()                       # but tasks still in flight
    f.task_done(t1)
    f.task_done(t2)
    assert f.finished()


def test_termination_waits_for_in_flight_tasks():
    """A worker must not quit while another in-flight task may still add links."""
    f = make(workers=2)
    f.add_seeds(["http://a.com/"])
    first = f.pop(0)
    got = []

    def other():
        got.append(f.pop(1))                      # blocks: queue empty but 1 in flight

    t = threading.Thread(target=other)
    t.start()
    time.sleep(0.2)
    assert t.is_alive()
    f.add_links(["http://a.com/child"], 1, first.url)
    f.task_done(first)
    t.join(2)
    assert got and got[0] is not None and got[0].url == "http://a.com/child"


def test_politeness_limits_parallel_requests_per_host():
    f = make(workers=4, max_per_domain=1)
    f.add_seeds(["http://a.com/1", "http://a.com/2", "http://b.com/1"])
    tasks = [f.pop(w, block=False) for w in range(4)]
    hosts = [t.host for t in tasks if t]
    assert sorted(hosts) == ["a.com", "b.com"]   # second a.com URL must wait


def test_politeness_delay():
    f = make(workers=1, delay=0.3)
    f.add_seeds(["http://a.com/1", "http://a.com/2"])
    t = f.pop(0)
    f.task_done(t)
    start = time.monotonic()
    f.pop(0)
    assert time.monotonic() - start >= 0.25


def test_close_releases_blocked_workers():
    f = make()
    f.add_seeds(["http://a.com/"])
    f.pop(0)
    out = []
    t = threading.Thread(target=lambda: out.append(f.pop(1)))
    t.start()
    time.sleep(0.1)
    f.close()
    t.join(2)
    assert out == [None]
