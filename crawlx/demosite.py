"""Local demo websites for testing and reproducible benchmarks.

Real websites are slow, rate-limited and change over time, which makes speedup
measurements noisy.  ``DemoSites`` starts several small websites on localhost,
each on its own port (so each one is a separate host for partitioning and
politeness).  Every page is generated deterministically and the server adds an
artificial network latency, so experiments are repeatable.

Each site has a topic, so the search engine has meaningful content to index.
Sites also contain a robots.txt with a disallowed area, broken links (404s)
and links to the other sites.
"""

from __future__ import annotations

import html
import random
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import List, Optional

TOPICS = [
    ("Parallel Computing", ["thread", "core", "speedup", "efficiency", "amdahl", "gustafson", "openmp",
                            "simd", "vectorization", "pipeline", "barrier", "parallelism", "multicore"]),
    ("Distributed Systems", ["consensus", "raft", "paxos", "replication", "partition", "latency", "node",
                             "cluster", "fault", "tolerance", "gossip", "leader", "quorum"]),
    ("Databases", ["index", "transaction", "query", "sql", "btree", "acid", "isolation", "join",
                   "schema", "normalization", "sharding", "replica", "optimizer"]),
    ("Machine Learning", ["model", "training", "gradient", "neural", "network", "dataset", "accuracy",
                          "regression", "classifier", "tensor", "overfitting", "epoch", "inference"]),
    ("Computer Networks", ["packet", "router", "tcp", "udp", "bandwidth", "protocol", "socket", "dns",
                           "http", "congestion", "throughput", "ethernet", "routing"]),
    ("Cyber Security", ["encryption", "cipher", "attack", "firewall", "malware", "authentication",
                        "vulnerability", "hash", "certificate", "phishing", "exploit", "privacy", "tls"]),
    ("Operating Systems", ["process", "scheduler", "kernel", "memory", "paging", "deadlock", "mutex",
                           "semaphore", "filesystem", "interrupt", "syscall", "virtual", "context"]),
    ("Web Development", ["html", "css", "javascript", "browser", "frontend", "backend", "api", "rest",
                         "framework", "rendering", "cookie", "session", "responsive"]),
    ("Cloud Computing", ["container", "kubernetes", "docker", "serverless", "scaling", "elastic",
                         "virtual", "machine", "region", "storage", "load", "balancer", "microservice"]),
    ("Data Science", ["statistics", "visualization", "pandas", "analysis", "correlation", "sampling",
                      "distribution", "outlier", "feature", "cleaning", "notebook", "insight", "trend"]),
]
COMMON = ["the", "a", "system", "method", "approach", "result", "performance", "design", "study", "example",
          "uses", "shows", "improves", "between", "with", "for", "and", "of", "in", "large", "fast", "simple"]


class _Site:
    def __init__(self, index: int, pages: int, latency_ms: float, jitter_ms: float, cross_links: float):
        self.index = index
        self.topic, self.words = TOPICS[index % len(TOPICS)]
        self.pages = pages
        self.latency = latency_ms / 1000.0
        self.jitter = jitter_ms / 1000.0
        self.cross_links = cross_links
        self.peers: List[str] = []
        self.base = ""
        self.hits = 0
        self.lock = threading.Lock()

    def page(self, n: int) -> str:
        rng = random.Random(self.index * 100_003 + n)
        kw = rng.sample(self.words, 3)
        title = f"{self.topic}: {kw[0].title()} and {kw[1].title()} (article {n})"
        paras = []
        for _ in range(rng.randint(3, 6)):
            words = [rng.choice(self.words if rng.random() < 0.35 else COMMON) for _ in range(rng.randint(40, 90))]
            paras.append("<p>" + html.escape(" ".join(words).capitalize()) + ".</p>")
        links = {(n + 1) % self.pages, n // 2}
        while len(links) < 6:
            links.add(rng.randrange(self.pages))
        anchors = [f'<a href="/page/{k}">{html.escape(self.topic)} article {k}</a>' for k in sorted(links)]
        if self.peers and rng.random() < self.cross_links:
            peer = rng.choice(self.peers)
            anchors.append(f'<a href="{peer}/page/{rng.randrange(self.pages)}">related article</a>')
        if n % 10 == 3:
            anchors.append('<a href="/missing/page">broken link</a>')
        if n % 25 == 0:
            anchors.append('<a href="/private/admin">private area</a>')
        nav = " | ".join(anchors)
        return (f"<!doctype html><html><head><meta charset='utf-8'><title>{html.escape(title)}</title>"
                f"<meta name='description' content='An article about {kw[0]}, {kw[1]} and {kw[2]} "
                f"in {self.topic.lower()}.'></head><body><h1>{html.escape(title)}</h1>"
                f"<h2>{html.escape(kw[2].title())} in practice</h2>{''.join(paras)}"
                f"<nav>{nav}</nav><script>var ignored = 'scripts are not indexed';</script></body></html>")

    def index_page(self) -> str:
        items = "".join(f'<li><a href="/page/{k}">{self.topic} article {k}</a></li>' for k in range(min(12, self.pages)))
        peers = "".join(f'<li><a href="{p}/">partner site</a></li>' for p in self.peers[:3])
        return (f"<!doctype html><html><head><title>{self.topic} Hub - home</title></head>"
                f"<body><h1>Welcome to the {self.topic} Hub</h1><ul>{items}</ul><ul>{peers}</ul></body></html>")


def _make_handler(site: _Site):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):  # silence
            pass

        def _send(self, code: int, body: str, ctype: str = "text/html; charset=utf-8") -> None:
            data = body.encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):  # noqa: N802
            with site.lock:
                site.hits += 1
            if self.path == "/robots.txt":
                return self._send(200, "User-agent: *\nDisallow: /private/\n", "text/plain")
            if site.latency or site.jitter:
                time.sleep(max(0.0, site.latency + random.uniform(-site.jitter, site.jitter)))
            if self.path in ("/", "/index.html"):
                return self._send(200, site.index_page())
            if self.path.startswith("/page/"):
                try:
                    n = int(self.path.split("/")[2])
                except (ValueError, IndexError):
                    n = -1
                if 0 <= n < site.pages:
                    return self._send(200, site.page(n))
            if self.path.startswith("/private/"):
                return self._send(200, "<html><body>secret - should never be crawled</body></html>")
            return self._send(404, "<html><head><title>Not found</title></head><body>404</body></html>")

    return Handler


class _QuietServer(ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request, client_address):  # clients closing keep-alive sockets is normal
        pass


class DemoSites:
    """Start ``count`` demo websites on localhost in background threads."""

    def __init__(self, count: int = 6, pages: int = 120, latency_ms: float = 60.0, jitter_ms: float = 15.0,
                 cross_links: float = 0.3, host: str = "127.0.0.1", skew: float = 1.0,
                 base_port: int = 0):
        self.count = count
        self.host = host
        self.sites: List[_Site] = []
        self.servers: List[ThreadingHTTPServer] = []
        for i in range(count):
            n = int(pages * skew) if i == 0 else pages        # skew: site 0 is bigger
            self.sites.append(_Site(i, max(1, n), latency_ms, jitter_ms, cross_links))
        self.base_port = base_port
        self._threads: List[threading.Thread] = []

    def start(self) -> "DemoSites":
        try:
            self._bind(self.base_port)
        except OSError:
            if not self.base_port:
                raise
            # a fixed port is taken (another CrawlX is running?): fall back to free ports
            for server in self.servers:
                server.server_close()
            self.servers = []
            self._bind(0)
        for site in self.sites:
            site.peers = [s.base for s in self.sites if s is not site]
        for server in self.servers:
            t = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.2}, daemon=True)
            t.start()
            self._threads.append(t)
        return self

    def _bind(self, base_port: int) -> None:
        for i, site in enumerate(self.sites):
            port = base_port + i if base_port else 0
            server = _QuietServer((self.host, port), _make_handler(site))
            site.base = f"http://{self.host}:{server.server_address[1]}"
            self.servers.append(server)

    @property
    def urls(self) -> List[str]:
        return [s.base + "/" for s in self.sites]

    @property
    def hits(self) -> int:
        return sum(s.hits for s in self.sites)

    def stop(self) -> None:
        for server in self.servers:
            server.shutdown()
            server.server_close()

    def __enter__(self) -> "DemoSites":
        return self.start()

    def __exit__(self, *exc) -> None:
        self.stop()


_shared: Optional[DemoSites] = None
_shared_lock = threading.Lock()


# The web app and the bundled demo index use the same 10 sites on fixed ports, so
# every crawl of the demo sites gets the same URLs: pages are updated instead of
# duplicated, and links stored in the database keep working.
DEMO_BASE_PORT = 8101
DEMO_SETTINGS = dict(count=10, pages=100, latency_ms=60, jitter_ms=15, base_port=DEMO_BASE_PORT)


def demo_site_name(host: str) -> Optional[str]:
    """Readable name of a built-in demo site from its ``host:port``, else None."""
    shared = _shared
    if shared is not None:           # the running demo sites (their ports may differ if 8101+ was taken)
        for site in shared.sites:
            if site.base.endswith("//" + (host or "")):
                return site.topic + " Hub"
    h, _, port = (host or "").rpartition(":")
    if h not in ("127.0.0.1", "localhost") or not port.isdigit():
        return None
    i = int(port) - DEMO_BASE_PORT
    if 0 <= i < DEMO_SETTINGS["count"]:
        return TOPICS[i % len(TOPICS)][0] + " Hub"
    return None


def shared_demo_sites() -> DemoSites:
    """One long-lived set of demo sites per process (used by the web app)."""
    global _shared
    with _shared_lock:
        if _shared is None:
            _shared = DemoSites(**DEMO_SETTINGS).start()
        return _shared
