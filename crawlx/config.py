"""Crawl configuration shared by the CLI, the web app and the benchmark."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import List

MODES = ("sequential", "threads", "processes")
STRATEGIES = ("static", "dynamic")


@dataclass
class CrawlConfig:
    seeds: List[str] = field(default_factory=list)

    # Parallelism
    mode: str = "threads"          # sequential | threads | processes
    workers: int = 4               # number of independent workers
    strategy: str = "dynamic"      # static (hash partitions only) | dynamic (work stealing)

    # Scope
    max_pages: int = 200           # stop after this many pages were fetched
    max_depth: int = 3             # link distance from a seed
    same_domain: bool = True       # only follow links inside the seed domains
    frontier_max: int = 100_000    # backpressure: max queued URLs

    # Politeness
    delay: float = 0.25            # min seconds between two request starts on one host
    max_per_domain: int = 2        # max concurrent requests to one host
    respect_robots: bool = True

    # Fetching
    timeout: float = 10.0
    max_bytes: int = 2_000_000
    user_agent: str = "CrawlX/1.0 (+educational PDC project)"

    # Storage
    store_text_chars: int = 50_000

    # Refuse private, loopback and link-local addresses (except the built-in demo
    # sites).  Turned on for the public hosted demo so visitors cannot make the
    # server fetch internal services.
    block_private: bool = False

    # Stop the crawl after this many seconds (0 = no limit); used on serverless hosts
    time_limit: float = 0.0

    def validate(self) -> "CrawlConfig":
        if self.mode not in MODES:
            raise ValueError(f"mode must be one of {MODES}")
        if self.strategy not in STRATEGIES:
            raise ValueError(f"strategy must be one of {STRATEGIES}")
        if not self.seeds:
            raise ValueError("at least one seed URL is required")
        if self.mode == "sequential":
            self.workers = 1
        if self.workers < 1:
            raise ValueError("workers must be >= 1")
        if self.max_pages < 1:
            raise ValueError("max_pages must be >= 1")
        if self.max_depth < 0:
            raise ValueError("max_depth must be >= 0")
        if self.max_per_domain < 1:
            raise ValueError("max_per_domain must be >= 1")
        if self.delay < 0:
            raise ValueError("delay must be >= 0")
        return self

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> "CrawlConfig":
        known = {k: v for k, v in data.items() if k in cls.__dataclass_fields__}
        return cls(**known)
