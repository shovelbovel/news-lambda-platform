"""Bronze-layer article record contract.

Single source of truth for the dict shape that scrapers emit to Kafka.
Mirrored in seed_data/_generate.py — keep them in sync.
"""
from __future__ import annotations

from typing import TypedDict


class ArticleRecord(TypedDict):
    article_id: str
    source: str
    url: str
    scraped_at: str
    raw_html: str
    raw_title: str
    raw_author: str
    raw_date_text: str
    raw_category: str
    raw_content: str


REQUIRED_FIELDS: frozenset[str] = frozenset(ArticleRecord.__annotations__.keys())


def validate(record: dict) -> None:
    """Raise ValueError if the record is missing any required field."""
    missing = REQUIRED_FIELDS - record.keys()
    if missing:
        raise ValueError(f"ArticleRecord missing fields: {sorted(missing)}")
