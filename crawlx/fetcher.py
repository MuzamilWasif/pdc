"""HTTP fetching with robots.txt support.

Each worker owns its own :class:`Fetcher` (and HTTP session), so workers never
share a socket.  The robots.txt cache can be shared between threads; it is
protected by a lock and fetches each host's robots.txt only once.
"""

from __future__ import annotations

import ipaddress
import socket
import threading
import time
from dataclasses import dataclass
from typing import Dict, Optional
from urllib import robotparser
from urllib.parse import urljoin, urlsplit

import requests

from .config import CrawlConfig


@dataclass
class FetchResult:
    url: str
    final_url: str = ""
    status: int = 0
    content_type: str = ""
    html: str = ""
    bytes: int = 0
    elapsed_ms: float = 0.0
    error: Optional[str] = None


class RobotsCache:
    """Thread-safe, per-host robots.txt cache."""

    def __init__(self, user_agent: str, timeout: float = 5.0):
        self.user_agent = user_agent
        self.timeout = timeout
        self._parsers: Dict[str, Optional[robotparser.RobotFileParser]] = {}
        self._locks: Dict[str, threading.Lock] = {}
        self._guard = threading.Lock()

    def _host_lock(self, host: str) -> threading.Lock:
        with self._guard:
            return self._locks.setdefault(host, threading.Lock())

    def allowed(self, url: str, session: requests.Session) -> bool:
        parts = urlsplit(url)
        host = f"{parts.scheme}://{parts.netloc}"
        if host not in self._parsers:
            with self._host_lock(host):          # only one thread downloads it
                if host not in self._parsers:
                    self._parsers[host] = self._load(host, session)
        parser = self._parsers[host]
        return True if parser is None else parser.can_fetch(self.user_agent, url)

    def _load(self, host: str, session: requests.Session) -> Optional[robotparser.RobotFileParser]:
        try:
            resp = session.get(f"{host}/robots.txt", timeout=self.timeout)
        except requests.RequestException:
            return None
        if resp.status_code >= 400:
            return None                           # no robots.txt -> everything allowed
        parser = robotparser.RobotFileParser()
        parser.parse(resp.text.splitlines())
        return parser


def is_private_target(url: str) -> bool:
    """True if ``url`` points at a private, loopback, link-local or reserved address.

    The built-in demo sites (127.0.0.1 on the fixed demo ports) are allowed.
    """
    from .demosite import demo_site_name
    parts = urlsplit(url)
    if demo_site_name(parts.netloc):
        return False
    host = parts.hostname or ""
    try:
        infos = socket.getaddrinfo(host, parts.port or (443 if parts.scheme == "https" else 80),
                                   proto=socket.IPPROTO_TCP)
    except (socket.gaierror, UnicodeError):
        return False                     # cannot resolve: the request itself will fail
    for info in infos:
        ip = ipaddress.ip_address(info[4][0].split("%")[0])
        if (ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved
                or ip.is_multicast or ip.is_unspecified):
            return True
    return False


class Fetcher:
    def __init__(self, config: CrawlConfig, robots: Optional[RobotsCache] = None):
        self.config = config
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": config.user_agent,
            "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.5",
        })
        adapter = requests.adapters.HTTPAdapter(pool_connections=16, pool_maxsize=16, max_retries=1)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
        self.robots = robots if robots is not None else RobotsCache(config.user_agent, config.timeout)

    def fetch(self, url: str) -> FetchResult:
        result = FetchResult(url=url, final_url=url)
        start = time.perf_counter()
        try:
            if self.config.block_private and is_private_target(url):
                result.error = "blocked: private network address"
                return result
            if self.config.respect_robots and not self.robots.allowed(url, self.session):
                result.error = "blocked by robots.txt"
                return result
            with self._get(url) as resp:
                if resp is None:
                    result.error = "blocked: redirect to a private network address"
                    return result
                result.status = resp.status_code
                result.final_url = resp.url
                result.content_type = resp.headers.get("Content-Type", "").split(";")[0].strip().lower()
                if resp.status_code >= 400:
                    result.error = f"HTTP {resp.status_code}"
                    return result
                if result.content_type and "html" not in result.content_type:
                    result.error = f"skipped content type {result.content_type}"
                    return result
                chunks, size = [], 0
                for chunk in resp.iter_content(64 * 1024):
                    chunks.append(chunk)
                    size += len(chunk)
                    if size >= self.config.max_bytes:
                        break
                raw = b"".join(chunks)
                result.bytes = len(raw)
                encoding = resp.encoding or resp.apparent_encoding or "utf-8"
                if encoding.lower() == "iso-8859-1" and b"charset" not in raw[:2048].lower():
                    encoding = "utf-8"  # requests' default for text/* is usually wrong
                result.html = raw.decode(encoding, errors="replace")
        except requests.RequestException as exc:
            result.error = f"{type(exc).__name__}: {exc}"[:300]
        finally:
            result.elapsed_ms = (time.perf_counter() - start) * 1000
        return result

    def _get(self, url: str):
        """GET with redirects; with ``block_private`` every redirect target is checked too."""
        if not self.config.block_private:
            return self.session.get(url, timeout=self.config.timeout, stream=True, allow_redirects=True)
        for _ in range(6):
            resp = self.session.get(url, timeout=self.config.timeout, stream=True, allow_redirects=False)
            location = resp.headers.get("Location")
            if not (resp.is_redirect and location):
                return resp
            resp.close()
            url = urljoin(url, location)
            if is_private_target(url):
                return _Blocked()
        return resp

    def close(self) -> None:
        self.session.close()


class _Blocked:
    """Context manager standing in for a refused response."""

    def __enter__(self):
        return None

    def __exit__(self, *exc):
        return False
