"""HTML extraction: title, description, headings, visible text and links."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import List, Tuple

import lxml.html
from lxml import etree

from .urls import normalize

_WS = re.compile(r"\s+")
_DROP_TAGS = ("script", "style", "noscript", "template", "svg", "iframe", "head")


@dataclass
class ParsedPage:
    title: str = ""
    description: str = ""
    headings: str = ""
    text: str = ""
    links: List[Tuple[str, str]] = field(default_factory=list)  # (url, anchor text)
    nofollow: bool = False

    @property
    def word_count(self) -> int:
        return len(self.text.split())


def _clean(value: str | None) -> str:
    return _WS.sub(" ", value or "").strip()


def _text(element) -> str:
    """Visible text with a space between text nodes, so "<p>a</p><p>b</p>" -> "a b"."""
    return _clean(" ".join(element.itertext()))


def parse_html(html: str, base_url: str, max_text_chars: int = 50_000) -> ParsedPage:
    page = ParsedPage()
    if not html or not html.strip():
        return page
    try:
        doc = lxml.html.document_fromstring(html)
    except (etree.ParserError, ValueError):
        return page

    # <base href> overrides the document URL for relative links.
    base_href = doc.xpath("//base/@href")
    if base_href:
        base_url = normalize(base_href[0], base_url) or base_url

    page.title = _clean(" ".join(doc.xpath("//title//text()")))[:500]
    desc = doc.xpath("//meta[translate(@name,'DESCRIPTION','description')='description']/@content") \
        or doc.xpath("//meta[@property='og:description']/@content")
    page.description = _clean(desc[0])[:1000] if desc else ""
    robots = " ".join(doc.xpath("//meta[translate(@name,'ROBTS','robts')='robots']/@content")).lower()
    page.nofollow = "nofollow" in robots

    seen = set()
    for a in doc.xpath("//a[@href]"):
        rel = (a.get("rel") or "").lower()
        if "nofollow" in rel:
            continue
        url = normalize(a.get("href"), base_url)
        if not url or url in seen:
            continue
        seen.add(url)
        page.links.append((url, _clean(a.text_content())[:200]))

    page.headings = " | ".join(
        t for t in (_text(h) for h in doc.xpath("//h1|//h2|//h3")) if t)[:2000]

    body = doc.find("body")
    root = body if body is not None else doc
    for bad in root.xpath("|".join(f"//{t}" for t in _DROP_TAGS)):
        bad.drop_tree()
    page.text = _text(root)[:max_text_chars]
    if not page.title:
        page.title = page.headings.split(" | ")[0][:500] if page.headings else ""
    return page
