"""BBC News (EN) parser. Same contract as Hespress; different selectors."""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup

from scrapers.common.article_schema import ArticleRecord

SOURCE_NAME = "bbc"


def _category_from_url(url: str) -> str:
    parts = urlparse(url).path.strip("/").split("/")
    # /news/<category>/<slug>
    if len(parts) >= 2 and parts[0] == "news":
        return parts[1].lower()
    return ""


def parse_homepage(html: str, *, base_url: str) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    out: list[dict] = []
    for a in soup.select("a.gs-c-promo-heading[href]"):
        href = a["href"]
        full = urljoin(base_url, href)
        out.append({"url": full, "category": _category_from_url(full)})
    return out


def _txt(node, default: str = "") -> str:
    return node.get_text(strip=True) if node is not None else default


def parse_article(*, html: str, url: str, category_hint: str = "") -> ArticleRecord:
    soup = BeautifulSoup(html, "html.parser")
    title = _txt(soup.select_one("h1#main-heading"))
    author = _txt(soup.select_one('[data-testid="byline-name"]'))
    date_text = _txt(soup.select_one('time[data-testid="timestamp"]'))
    category = category_hint or _category_from_url(url)
    blocks = soup.select('[data-component="text-block"] p')
    content = "\n\n".join(p.get_text(strip=True) for p in blocks)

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
