"""URL helpers: normalisation, fingerprints and partitioning keys."""

from __future__ import annotations

import hashlib
import zlib
from urllib.parse import urldefrag, urljoin, urlsplit, urlunsplit, parse_qsl, urlencode

_DEFAULT_PORTS = {"http": 80, "https": 443}
_SKIP_EXTENSIONS = (
    ".jpg", ".jpeg", ".png", ".gif", ".svg", ".webp", ".ico", ".bmp",
    ".pdf", ".zip", ".gz", ".tar", ".rar", ".7z", ".exe", ".dmg", ".iso",
    ".mp3", ".mp4", ".avi", ".mov", ".wmv", ".webm", ".ogg", ".wav",
    ".css", ".js", ".json", ".xml", ".rss", ".woff", ".woff2", ".ttf",
    ".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx",
)


def normalize(url: str, base: str | None = None) -> str | None:
    """Return a canonical absolute http(s) URL, or None if it should be ignored."""
    if not url:
        return None
    url = url.strip()
    if base:
        url = urljoin(base, url)
    url, _ = urldefrag(url)
    try:
        parts = urlsplit(url)
    except ValueError:
        return None
    scheme = parts.scheme.lower()
    if scheme not in _DEFAULT_PORTS:
        return None
    host = (parts.hostname or "").lower().rstrip(".")
    if not host:
        return None
    try:
        port = parts.port
    except ValueError:
        return None
    netloc = host if port in (None, _DEFAULT_PORTS[scheme]) else f"{host}:{port}"
    path = parts.path or "/"
    if path.lower().endswith(_SKIP_EXTENSIONS):
        return None
    # Sort query parameters and drop common tracking parameters.
    query = urlencode(sorted(
        (k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True)
        if not k.lower().startswith("utm_")
    ))
    return urlunsplit((scheme, netloc, path, query, ""))


def host_of(url: str) -> str:
    """The politeness / partitioning key of a URL (host[:port])."""
    return urlsplit(url).netloc.lower()


def fingerprint(url: str) -> str:
    """SHA-1 fingerprint used for de-duplication (same idea as Frontera)."""
    return hashlib.sha1(url.encode("utf-8")).hexdigest()


def partition_of(host: str, partitions: int) -> int:
    """Stable host -> partition mapping (CRC32 hash, identical in every process)."""
    return zlib.crc32(host.encode("utf-8")) % partitions


def site_key(host: str) -> str:
    """The 'site' a host belongs to, used for the same-domain scope rule.

    ``www.example.com`` and ``example.com`` (and any sub-domain such as
    ``blog.example.com``) belong to the site ``example.com``; the port is kept so
    that local demo sites on different ports count as different sites.
    """
    name, sep, port = host.partition(":")
    if name.startswith("www."):
        name = name[4:]
    labels = name.split(".")
    if len(labels) > 2 and not name.replace(".", "").isdigit():
        # keep the last two labels, or three for e.g. example.co.uk / example.com.pk
        keep = 3 if len(labels[-1]) == 2 and labels[-2] in _SECOND_LEVEL else 2
        name = ".".join(labels[-keep:])
    return name + sep + port


_SECOND_LEVEL = {"co", "com", "ac", "edu", "gov", "org", "net", "gob", "or", "ne"}
