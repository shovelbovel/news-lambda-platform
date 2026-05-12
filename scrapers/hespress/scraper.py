"""Hespress (FR) parser.

Pure functions: HTML in, ArticleRecord-shaped dicts out. No I/O.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from urllib.parse import urljoin

from bs4 import BeautifulSoup

from scrapers.common.article_schema import ArticleRecord

SOURCE_NAME = "hespress"


def parse_homepage(html: str, *, base_url: str) -> list[dict]:
    """Extract article links + category hints from the homepage HTML.

    Returns a list of dicts: {"url": str, "category": str}.
    """
    soup = BeautifulSoup(html, "html.parser")
    out: list[dict] = []
    for block in soup.select(".cover-article"):
        a = block.find("a", href=True)
        cat = block.find(class_="cat")
        if not a:
            continue
        out.append({
            "url": urljoin(base_url, a["href"]),
            "category": cat.get_text(strip=True).lower() if cat else "",
        })
    return out


def _txt(node, default: str = "") -> str:
    return node.get_text(strip=True) if node is not None else default


def parse_article(*, html: str, url: str, category_hint: str = "") -> ArticleRecord:
    """Parse a single article HTML page into an ArticleRecord."""
    soup = BeautifulSoup(html, "html.parser")
    title = _txt(soup.select_one("h1.post-title"))
    author = _txt(soup.select_one(".author"))
    date_text = _txt(soup.select_one("time"))
    category = _txt(soup.select_one(".cat"), default=category_hint).lower()
    content_node = soup.select_one(".article-content")
    if content_node is not None:
        paragraphs = [p.get_text(strip=True) for p in content_node.find_all("p")]
        content = "\n\n".join(paragraphs)
    else:
        content = ""

    return ArticleRecord(
        article_id=str(uuid.uuid4()),
        source=SOURCE_NAME,
        url=url,
        scraped_at=datetime.now(timezone.utc).isoformat(),
        raw_html=html,
        raw_title=title,
        raw_author=author,
        raw_date_text=date_text,
        raw_category=category,
        raw_content=content,
    )
