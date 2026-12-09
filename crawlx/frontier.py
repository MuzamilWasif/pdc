"""The URL frontier: the shared, synchronised work pool of the crawler.

Design (inspired by Frontera's partitioned frontier):

* **Partitioning** - every URL is placed in partition ``crc32(host) % P``.  All
  URLs of one host land in the same partition, so with the *static* strategy
  one worker owns a host completely (no coordination needed for politeness).
* **Load balancing** - with the *dynamic* strategy, a worker whose own
  partition has no ready work *steals* from the fullest other partition.
* **Politeness** - at most ``max_per_domain`` requests in flight per host and
  at least ``delay`` seconds between two request starts on the same host.
* **De-duplication** - a set of SHA-1 URL fingerprints.
* **Backpressure** - at most ``frontier_max`` queued URLs; extra ones are dropped.
* **Termination detection** - the crawl is finished when every partition is
  empty *and* no task is in flight (an in-flight task may still add links).

Every public method takes the single frontier lock; workers block on a
condition variable instead of busy-waiting.
"""

from __future__ import annotations

import threading
import time
from collections import OrderedDict, deque
from dataclasses import dataclass
from typing import Dict, Iterable, Optional, Set, Tuple

from .config import CrawlConfig
from .urls import fingerprint, host_of, partition_of, site_key


@dataclass
class Task:
    url: str
    depth: int
    parent: Optional[str]
    host: str
    partition: int
    stolen: bool = False


class _Partition:
    """URLs of one partition, grouped by host and served round-robin."""

    def __init__(self) -> None:
        self.hosts: "OrderedDict[str, deque]" = OrderedDict()
        self.size = 0

    def push(self, task: Task) -> None:
        self.hosts.setdefault(task.host, deque()).append(task)
        self.size += 1

    def pop_ready(self, can_start) -> Tuple[Optional[Task], float]:
        """Pop from the first host that may be contacted now.

        Returns ``(task, 0)`` or ``(None, seconds_until_some_host_is_ready)``.
        """
        best_wait = float("inf")
        for host in list(self.hosts):
            wait = can_start(host)
            if wait <= 0:
                queue = self.hosts[host]
                task = queue.popleft()
                if queue:
                    self.hosts.move_to_end(host)   # round-robin between hosts
                else:
                    del self.hosts[host]
                self.size -= 1
                return task, 0.0
            best_wait = min(best_wait, wait)
        return None, best_wait


class Frontier:
    def __init__(self, config: CrawlConfig, partitions: Optional[int] = None):
        self.config = config
        self.num_partitions = partitions or max(1, config.workers)
        self.partitions = [_Partition() for _ in range(self.num_partitions)]
        self.lock = threading.Lock()
        self.cond = threading.Condition(self.lock)
        self.seen: Set[str] = set()
        self.allowed_sites: Set[str] = set()
        self.host_inflight: Dict[str, int] = {}
        self.host_next_start: Dict[str, float] = {}
        self.in_flight = 0
        self.dispatched = 0
        self.closed = False
        # statistics
        self.enqueued = 0
        self.duplicates = 0
        self.dropped_scope = 0
        self.dropped_depth = 0
        self.dropped_full = 0
        self.steals = [0] * self.num_partitions
        self.lock_waits = 0

    # ------------------------------------------------------------------ input
    def add_seeds(self, urls: Iterable[str]) -> int:
        urls = list(urls)                       # may be a generator: it is read twice
        with self.cond:
            for url in urls:
                self.allowed_sites.add(site_key(host_of(url)))
            added = sum(self._add(url, 0, None) for url in urls)
            self.cond.notify_all()
            return added

    def add_links(self, urls: Iterable[str], depth: int, parent: Optional[str]) -> int:
        with self.cond:
            added = sum(self._add(url, depth, parent) for url in urls)
            if added:
                self.cond.notify_all()
            return added

    def _add(self, url: str, depth: int, parent: Optional[str]) -> int:
        fp = fingerprint(url)
        if fp in self.seen:
            self.duplicates += 1
            return 0
        if depth > self.config.max_depth:
            self.dropped_depth += 1
            return 0
        host = host_of(url)
        if self.config.same_domain and depth > 0 and site_key(host) not in self.allowed_sites:
            self.dropped_scope += 1
            return 0
        if self.size >= self.config.frontier_max:
            self.dropped_full += 1
            return 0
        self.seen.add(fp)
        pid = partition_of(host, self.num_partitions)
        self.partitions[pid].push(Task(url, depth, parent, host, pid))
        self.enqueued += 1
        return 1

    # ----------------------------------------------------------------- output
    def pop(self, worker_id: int, block: bool = True) -> Optional[Task]:
        """Give the next task to ``worker_id``.

        Blocking mode returns ``None`` only when the crawl is over.  Non-blocking
        mode returns ``None`` whenever nothing is ready right now.
        """
        with self.cond:
            while True:
                if self.closed or self.dispatched >= self.config.max_pages:
                    return None
                task, wait = self._try_pop(worker_id)
                if task is not None:
                    self.in_flight += 1
                    self.dispatched += 1
                    self.host_inflight[task.host] = self.host_inflight.get(task.host, 0) + 1
                    self.host_next_start[task.host] = time.monotonic() + self.config.delay
                    return task
                if self._finished_locked():
                    self.cond.notify_all()
                    return None
                if not block:
                    return None
                self.lock_waits += 1
                self.cond.wait(timeout=min(max(wait, 0.005), 0.5))

    def _can_start(self, host: str) -> float:
        if self.host_inflight.get(host, 0) >= self.config.max_per_domain:
            return 0.05  # re-check after some request finishes (we are notified anyway)
        return self.host_next_start.get(host, 0.0) - time.monotonic()

    def _try_pop(self, worker_id: int) -> Tuple[Optional[Task], float]:
        own = worker_id % self.num_partitions
        task, wait = self.partitions[own].pop_ready(self._can_start)
        if task is not None or self.config.strategy == "static":
            return task, wait
        # Dynamic load balancing: steal from the most loaded other partition.
        victims = sorted((p for p in range(self.num_partitions) if p != own and self.partitions[p].size),
                         key=lambda p: self.partitions[p].size, reverse=True)
        for victim in victims:
            stolen, w = self.partitions[victim].pop_ready(self._can_start)
            if stolen is not None:
                stolen.stolen = True
                self.steals[own] += 1
                return stolen, 0.0
            wait = min(wait, w)
        return None, wait

    def task_done(self, task: Task) -> None:
        """Must be called after the task's links were added."""
        with self.cond:
            self.in_flight -= 1
            self.host_inflight[task.host] -= 1
            self.cond.notify_all()

    # ---------------------------------------------------------------- control
    def close(self) -> None:
        with self.cond:
            self.closed = True
            self.cond.notify_all()

    @property
    def size(self) -> int:
        return sum(p.size for p in self.partitions)

    def _finished_locked(self) -> bool:
        if self.in_flight:
            return False
        return self.closed or self.size == 0 or self.dispatched >= self.config.max_pages

    def finished(self) -> bool:
        with self.lock:
            return self._finished_locked()

    def snapshot(self) -> dict:
        with self.lock:
            return {
                "queued": self.size,
                "partition_sizes": [p.size for p in self.partitions],
                "in_flight": self.in_flight,
                "dispatched": self.dispatched,
                "seen": len(self.seen),
                "enqueued": self.enqueued,
                "duplicates": self.duplicates,
                "dropped_scope": self.dropped_scope,
                "dropped_depth": self.dropped_depth,
                "dropped_full": self.dropped_full,
                "steals": list(self.steals),
                "lock_waits": self.lock_waits,
            }

