"""Synthetic news article generator for seeding the Bronze layer.

Produces JSON files matching the Bronze schema documented in
docs/superpowers/specs/2026-05-12-news-platform-design.md §4.1.
"""
from __future__ import annotations

import argparse
import json
import os
import random
import sys
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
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


SOURCES = ("hespress", "bbc")
CATEGORIES_BY_SOURCE: dict[str, tuple[str, ...]] = {
    "hespress": ("politique", "economie", "sport", "societe", "culture"),
    "bbc": ("world", "business", "sport", "tech", "science"),
}
LANG_BY_SOURCE = {"hespress": "fr", "bbc": "en"}

# Word banks per language for plausibly-shaped content
_FR_WORDS = (
    "gouvernement reforme conseil parlement ministre president decision economie marche "
    "investissement industrie banque inflation taux travail emploi syndicat employeur "
    "ecole universite etudiant recherche climat environnement transition energie"
).split()
_EN_WORDS = (
    "government policy minister parliament president decision economy market investment "
    "industry bank inflation rate labour employment union employer school university "
    "student research climate environment transition energy security election"
).split()
_WORDS = {"fr": _FR_WORDS, "en": _EN_WORDS}


def _make_title(rng: random.Random, lang: str) -> str:
    words = rng.sample(_WORDS[lang], k=rng.randint(5, 9))
    return " ".join(w.capitalize() for w in words)


def _make_content(rng: random.Random, lang: str, word_count: int) -> str:
    body = " ".join(rng.choices(_WORDS[lang], k=word_count))
    return body + "."


def _make_html(title: str, body: str) -> str:
    return f"<html><body><h1>{title}</h1><p>{body}</p></body></html>"


def _make_record(rng: random.Random, *, force_invalid: bool) -> ArticleRecord:
    source = rng.choice(SOURCES)
    lang = LANG_BY_SOURCE[source]
    category = rng.choice(CATEGORIES_BY_SOURCE[source])
    word_count = rng.randint(80, 600)
    title = _make_title(rng, lang)
    content = _make_content(rng, lang, word_count)
    slug = "-".join(title.lower().split())[:60]
    article_uuid = str(uuid.UUID(int=rng.getrandbits(128)))
    url = f"https://www.{source}.example/{category}/{slug}-{article_uuid[:8]}"
    publish_offset_days = rng.randint(0, 14)
    publish_date = datetime.now(timezone.utc) - timedelta(days=publish_offset_days)
    raw_date_text = publish_date.strftime(
        "%d %B %Y" if lang == "fr" else "%d %b %Y"
    )

    if force_invalid:
        # Three flavors of invalidity, distributed roughly evenly
        kind = rng.choice(("no_title", "no_content", "no_date"))
        if kind == "no_title":
            title = ""
        elif kind == "no_content":
            content = ""
        else:
            raw_date_text = ""

    return ArticleRecord(
        article_id=article_uuid,
        source=source,
        url=url,
        scraped_at=datetime.now(timezone.utc).isoformat(),
        raw_html=_make_html(title, content),
        raw_title=title,
        raw_author=f"{lang.upper()} Reporter {rng.randint(1, 20)}",
        raw_date_text=raw_date_text,
        raw_category=category,
        raw_content=content,
    )


def generate_articles(
    *,
    count: int,
    out_dir: Path,
    seed: int = 0,
    invalid_fraction: float = 0.05,
) -> list[ArticleRecord]:
    rng = random.Random(seed)
    out_dir.mkdir(parents=True, exist_ok=True)
    records: list[ArticleRecord] = []
    for i in range(count):
        force_invalid = rng.random() < invalid_fraction
        rec = _make_record(rng, force_invalid=force_invalid)
        records.append(rec)
        (out_dir / f"{rec['article_id']}.json").write_text(
            json.dumps(rec, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
    return records


def _upload_to_minio(src_dir: Path) -> int:
    import boto3
    from botocore.client import Config

    endpoint = os.environ.get("MINIO_ENDPOINT", "http://localhost:9000")
    bucket = os.environ.get("MINIO_BUCKET_BRONZE", "bronze")
    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=os.environ["MINIO_ROOT_USER"],
        aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
        config=Config(signature_version="s3v4"),
    )
    uploaded = 0
    for f in src_dir.glob("*.json"):
        rec = json.loads(f.read_text(encoding="utf-8"))
        dt = rec["scraped_at"][:10]
        key = f"streaming/source={rec['source']}/dt={dt}/{f.name}"
        s3.upload_file(str(f), bucket, key)
        uploaded += 1
    return uploaded


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--count", type=int, default=200)
    p.add_argument("--out", type=Path, default=Path("seed_data/articles"))
    p.add_argument("--seed", type=int, default=42)
    p.add_argument(
        "--upload-only",
        action="store_true",
        help="Skip generation and just upload existing files from --src to MinIO",
    )
    p.add_argument("--src", type=Path, default=Path("seed_data/articles"))
    args = p.parse_args(argv)

    if args.upload_only:
        n = _upload_to_minio(args.src)
        print(f"Uploaded {n} article(s) to MinIO bronze bucket.")
        return 0

    records = generate_articles(count=args.count, out_dir=args.out, seed=args.seed)
    print(f"Generated {len(records)} article(s) under {args.out}/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
