"""Vercel entry point: exposes the CrawlX FastAPI app as a serverless function."""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from crawlx.web.app import create_app  # noqa: E402

app = create_app()
