import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from crawlx.demosite import DemoSites  # noqa: E402
from crawlx.storage import Database  # noqa: E402


@pytest.fixture(scope="session")
def sites():
    with DemoSites(count=4, pages=40, latency_ms=10, jitter_ms=2) as s:
        yield s


@pytest.fixture
def db(tmp_path):
    return Database(str(tmp_path / "test.db"))
