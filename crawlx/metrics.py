"""Performance metrics used in the PDC analysis.

* Speedup        S(p) = T(1) / T(p)
* Efficiency     E(p) = S(p) / p
* Karp-Flatt     e(p) = (1/S - 1/p) / (1 - 1/p)    experimentally measured serial fraction
* Amdahl         S(p) = 1 / (f + (1 - f) / p)       prediction from a serial fraction f
* Load imbalance  max(work_i) / mean(work_i)       (1.0 = perfectly balanced)
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from statistics import mean
from typing import Iterable, List, Optional


@dataclass
class WorkerStats:
    worker_id: int
    pages: int = 0
    errors: int = 0
    bytes: int = 0
    links: int = 0
    busy_s: float = 0.0      # time spent fetching + parsing
    fetch_ms: float = 0.0    # network time only
    steals: int = 0          # tasks taken from another worker's partition

    def to_dict(self) -> dict:
        return asdict(self)


def speedup(t1: float, tp: float) -> float:
    return t1 / tp if tp > 0 else 0.0


def efficiency(s: float, p: int) -> float:
    return s / p if p > 0 else 0.0


def karp_flatt(s: float, p: int) -> Optional[float]:
    if p <= 1 or s <= 0:
        return None
    return (1.0 / s - 1.0 / p) / (1.0 - 1.0 / p)


def amdahl(f: float, p: int) -> float:
    return 1.0 / (f + (1.0 - f) / p)


def imbalance(values: Iterable[float]) -> float:
    values = list(values)
    if not values or mean(values) == 0:
        return 1.0
    return max(values) / mean(values)


def estimate_serial_fraction(points: List[tuple]) -> Optional[float]:
    """Average Karp-Flatt over (p, speedup) points with p > 1, clamped to [0, 1]."""
    fs = [karp_flatt(s, p) for p, s in points if p > 1 and s > 0]
    fs = [f for f in fs if f is not None]
    if not fs:
        return None
    return min(1.0, max(0.0, mean(fs)))
