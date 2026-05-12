# News Platform — Phase 1: Foundation & Ingestion Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the foundation (repo scaffolding, Docker Compose skeleton, MinIO, Postgres, Kafka) and the ingestion path (Hespress + BBC scrapers → Kafka → stream-writer → MinIO Bronze), plus a synthetic seed dataset generator. At the end, `docker compose up` boots ingestion infrastructure and articles land as JSON in MinIO Bronze.

**Architecture:** Single-host Docker Compose. Python 3.11 services (Flask scrapers + async stream-writer). Kafka (Bitnami) as event bus. MinIO as S3-compatible object store. Postgres reserved for Phase 2 (we boot it now to confirm the network works). TDD with `pytest` — every code change is preceded by a failing test.

**Tech Stack:** Python 3.11, Flask 3.x, requests 2.32, BeautifulSoup4 4.12, confluent-kafka 2.5, boto3 1.35, Bitnami Kafka 3.7, Bitnami Zookeeper 3.9, MinIO RELEASE.2024-08, Postgres 16-alpine, pytest 8.x + responses + moto.

**Spec reference:** [docs/superpowers/specs/2026-05-12-news-platform-design.md](../specs/2026-05-12-news-platform-design.md)

---

## File structure produced by this plan

```
architecture/
├── .env.example
├── .gitignore                          (exists)
├── docker-compose.yml                  (NEW — services up to ingestion only)
├── Makefile                            (NEW)
├── README.md                           (NEW — quick-start, expanded later)
├── pyproject.toml                      (NEW — root, defines pytest config)
├── seed_data/
│   ├── _generate.py                    (NEW — synthetic article generator)
│   └── .gitkeep
├── scrapers/
│   ├── common/
│   │   ├── __init__.py
│   │   ├── kafka_producer.py           (NEW — shared producer)
│   │   └── article_schema.py           (NEW — dict-shape contract)
│   ├── hespress/
│   │   ├── Dockerfile
│   │   ├── app.py                      (Flask /scrape endpoint)
│   │   ├── scraper.py                  (BS4 parsing logic)
│   │   ├── requirements.txt
│   │   └── tests/
│   │       ├── __init__.py
│   │       ├── fixtures/
│   │       │   ├── homepage.html
│   │       │   └── article.html
│   │       ├── test_scraper.py
│   │       └── test_app.py
│   └── bbc/                            (same shape as hespress/)
├── stream_writer/
│   ├── Dockerfile
│   ├── main.py
│   ├── requirements.txt
│   └── tests/
│       ├── __init__.py
│       └── test_main.py
├── postgres/
│   └── init.sql                        (NEW — schema only, no tables yet)
└── tests/
    └── integration/
        └── test_phase1_ingestion.py    (NEW — end-to-end check)
```

---

## Phase A — Repository scaffold

### Task 1: Root scaffolding (env, Makefile, pyproject, README skeleton)

**Files:**
- Create: `.env.example`
- Create: `Makefile`
- Create: `pyproject.toml`
- Create: `README.md`
- Create: `seed_data/.gitkeep`

- [ ] **Step 1: Write `.env.example`**

```bash
# .env.example — copy to .env and adjust
# ====== MinIO ======
MINIO_ROOT_USER=admin
MINIO_ROOT_PASSWORD=changeme123
MINIO_BUCKET_BRONZE=bronze
MINIO_BUCKET_SILVER=silver
MINIO_BUCKET_GOLD=gold
MINIO_ENDPOINT=http://minio:9000

# ====== Postgres ======
POSTGRES_USER=dwh
POSTGRES_PASSWORD=changeme123
POSTGRES_DB=analytics

# ====== Kafka ======
KAFKA_BROKER=kafka:9092
KAFKA_TOPIC_ARTICLES_RAW=articles.raw
KAFKA_TOPIC_PIPELINE_EVENTS=pipeline.events

# ====== Scrapers ======
SCRAPE_RATE_LIMIT_RPS=1
SCRAPE_USER_AGENT=NewsScraper/1.0 (educational project; contact: chouaibikt1@gmail.com)
```

- [ ] **Step 2: Write `Makefile`**

```makefile
.PHONY: help up down logs seed test clean smoke doctor

help:
	@echo "Targets:"
	@echo "  up      - docker compose up -d, wait for healthy services"
	@echo "  down    - docker compose down"
	@echo "  logs    - tail logs from all services"
	@echo "  seed    - generate + upload synthetic articles to MinIO bronze"
	@echo "  test    - run pytest unit tests"
	@echo "  smoke   - run integration test (boots minimal subset)"
	@echo "  clean   - DESTRUCTIVE: down -v (wipes all volumes)"
	@echo "  doctor  - check Docker resources are sufficient"

up:
	docker compose up -d
	@echo "Waiting for services..."
	@docker compose ps

down:
	docker compose down

logs:
	docker compose logs -f --tail=50

test:
	python -m pytest -q scrapers/ stream_writer/

smoke:
	python -m pytest -q tests/integration/

clean:
	docker compose down -v

doctor:
	@echo "Checking Docker resources..."
	@docker info | grep -E "Total Memory|CPUs"
	@echo "(Need: >= 12 GB RAM allocated to Docker, >= 4 CPUs)"

seed:
	python seed_data/_generate.py --count 200 --out seed_data/articles
	python seed_data/_generate.py --upload-only --src seed_data/articles
```

- [ ] **Step 3: Write `pyproject.toml`**

```toml
[tool.pytest.ini_options]
testpaths = ["scrapers", "stream_writer", "tests"]
pythonpath = ["."]
addopts = "-ra --strict-markers"
markers = [
    "integration: requires Docker to be running",
]
```

- [ ] **Step 4: Write `README.md` skeleton**

```markdown
# News Media Big Data Platform

A Lambda-architecture pipeline scraping Hespress (FR) and BBC News (EN), processing
articles through a Medallion lake (Bronze/Silver/Gold) and visualizing trends.

## Quick start

```bash
cp .env.example .env
make up
make seed
```

Then open:
- Superset (dashboards): http://localhost:8088
- MinIO console: http://localhost:9001
- NiFi: https://localhost:8443/nifi

Full docs in [docs/](docs/).

## Current status

Phase 1 (Ingestion) — in progress. Phase 2 (Processing) and Phase 3 (Viz) to follow.
```

- [ ] **Step 5: Create `seed_data/.gitkeep`**

```bash
touch seed_data/.gitkeep
```

- [ ] **Step 6: Commit**

```bash
git add .env.example Makefile pyproject.toml README.md seed_data/.gitkeep
git commit -m "chore: repo scaffolding (env, make, pytest, readme)"
```

---

### Task 2: docker-compose with MinIO + Postgres only

**Files:**
- Create: `docker-compose.yml`
- Create: `postgres/init.sql`

- [ ] **Step 1: Write `postgres/init.sql`**

```sql
-- Postgres init: create analytics schema for Phase 2 Gold tables.
-- Tables themselves are created by Spark jobs in Phase 2.
CREATE SCHEMA IF NOT EXISTS analytics;
GRANT ALL ON SCHEMA analytics TO CURRENT_USER;
```

- [ ] **Step 2: Write `docker-compose.yml` (MinIO + Postgres only)**

```yaml
name: news-platform

networks:
  platform:
    driver: bridge

volumes:
  minio_data:
  postgres_data:

services:

  minio:
    image: minio/minio:RELEASE.2024-08-29T01-40-52Z
    container_name: minio
    command: server /data --console-address ":9001"
    environment:
      MINIO_ROOT_USER: ${MINIO_ROOT_USER}
      MINIO_ROOT_PASSWORD: ${MINIO_ROOT_PASSWORD}
    ports:
      - "9000:9000"
      - "9001:9001"
    volumes:
      - minio_data:/data
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:9000/minio/health/live"]
      interval: 10s
      timeout: 5s
      retries: 5
    mem_limit: 512m
    networks: [platform]

  minio-bootstrap:
    image: minio/mc:RELEASE.2024-08-26T22-10-09Z
    container_name: minio-bootstrap
    depends_on:
      minio:
        condition: service_healthy
    environment:
      MINIO_ROOT_USER: ${MINIO_ROOT_USER}
      MINIO_ROOT_PASSWORD: ${MINIO_ROOT_PASSWORD}
      MINIO_BUCKET_BRONZE: ${MINIO_BUCKET_BRONZE}
      MINIO_BUCKET_SILVER: ${MINIO_BUCKET_SILVER}
      MINIO_BUCKET_GOLD: ${MINIO_BUCKET_GOLD}
    entrypoint: >
      /bin/sh -c "
      mc alias set local http://minio:9000 $$MINIO_ROOT_USER $$MINIO_ROOT_PASSWORD &&
      mc mb --ignore-existing local/$$MINIO_BUCKET_BRONZE &&
      mc mb --ignore-existing local/$$MINIO_BUCKET_SILVER &&
      mc mb --ignore-existing local/$$MINIO_BUCKET_GOLD &&
      echo 'Buckets ready.'
      "
    networks: [platform]
    restart: "no"

  postgres-dwh:
    image: postgres:16-alpine
    container_name: postgres-dwh
    environment:
      POSTGRES_USER: ${POSTGRES_USER}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
      POSTGRES_DB: ${POSTGRES_DB}
    ports:
      - "5432:5432"
    volumes:
      - postgres_data:/var/lib/postgresql/data
      - ./postgres/init.sql:/docker-entrypoint-initdb.d/init.sql:ro
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U $$POSTGRES_USER -d $$POSTGRES_DB"]
      interval: 10s
      timeout: 5s
      retries: 5
    mem_limit: 1g
    networks: [platform]
```

- [ ] **Step 3: Verify locally (manual, optional for the engineer building this)**

Run: `cp .env.example .env && docker compose up -d minio minio-bootstrap postgres-dwh`
Expected: all three containers reach `healthy` / exit-0 within ~30s. Browser to `http://localhost:9001` shows three empty buckets `bronze`, `silver`, `gold`.
Then: `docker compose down`.

> If you cannot run Docker here (per project constraint), skip this step and trust the integration test in Task 12 (CI / friend's machine).

- [ ] **Step 4: Commit**

```bash
git add docker-compose.yml postgres/init.sql
git commit -m "feat(compose): add minio + postgres services with healthchecks"
```

---

## Phase B — Seed data generator (no Docker needed)

### Task 3: Synthetic article generator

The seed produces ~200 article JSONs with realistic variety: 2 sources, 2 languages, multiple categories, varying word counts, plus a controlled fraction of intentionally-invalid records so DQ rejection is visible in Phase 2.

**Files:**
- Create: `seed_data/_generate.py`
- Create: `seed_data/tests/__init__.py`
- Create: `seed_data/tests/test_generate.py`
- Create: `seed_data/requirements.txt`

- [ ] **Step 1: Write `seed_data/requirements.txt`**

```
boto3==1.35.36
```

- [ ] **Step 2: Write the failing test `seed_data/tests/test_generate.py`**

```python
import json
from pathlib import Path

from seed_data._generate import generate_articles, ArticleRecord


def test_generate_articles_default_count(tmp_path: Path) -> None:
    out = tmp_path / "articles"
    records = generate_articles(count=10, out_dir=out, seed=42)
    files = list(out.glob("*.json"))
    assert len(records) == 10
    assert len(files) == 10


def test_generated_records_have_required_fields(tmp_path: Path) -> None:
    records = generate_articles(count=5, out_dir=tmp_path, seed=1)
    required = {
        "article_id", "source", "url", "scraped_at",
        "raw_html", "raw_title", "raw_author",
        "raw_date_text", "raw_category", "raw_content",
    }
    for rec in records:
        assert required.issubset(rec.keys())


def test_generator_is_deterministic_with_seed(tmp_path: Path) -> None:
    a = generate_articles(count=5, out_dir=tmp_path / "a", seed=99)
    b = generate_articles(count=5, out_dir=tmp_path / "b", seed=99)
    # Compare on stable fields (scraped_at differs by wall clock; URL/title shouldn't)
    assert [r["url"] for r in a] == [r["url"] for r in b]
    assert [r["raw_title"] for r in a] == [r["raw_title"] for r in b]


def test_generated_mix_of_sources(tmp_path: Path) -> None:
    records = generate_articles(count=50, out_dir=tmp_path, seed=7)
    sources = {r["source"] for r in records}
    assert sources == {"hespress", "bbc"}


def test_generates_some_invalid_records_for_dq_demo(tmp_path: Path) -> None:
    # ~5% of records should have a missing/empty field to exercise DQ later.
    records = generate_articles(count=200, out_dir=tmp_path, seed=11, invalid_fraction=0.05)
    invalid_count = sum(
        1 for r in records
        if not r["raw_title"] or not r["raw_content"] or not r["raw_date_text"]
    )
    assert 5 <= invalid_count <= 20  # between 2.5% and 10% (loose bound)


def test_written_files_are_valid_json(tmp_path: Path) -> None:
    generate_articles(count=3, out_dir=tmp_path, seed=2)
    for f in tmp_path.glob("*.json"):
        data = json.loads(f.read_text(encoding="utf-8"))
        assert "article_id" in data
```

- [ ] **Step 3: Run test to verify it fails**

Run: `python -m pytest seed_data/tests/test_generate.py -q`
Expected: `ModuleNotFoundError: No module named 'seed_data._generate'`

- [ ] **Step 4: Write `seed_data/_generate.py`**

```python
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
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `python -m pytest seed_data/tests/test_generate.py -q`
Expected: 6 passed.

- [ ] **Step 6: Generate the seed dataset and commit it**

Run: `python seed_data/_generate.py --count 200 --out seed_data/articles --seed 42`
Expected output: `Generated 200 article(s) under seed_data/articles/`

```bash
git add seed_data/
git commit -m "feat(seed): synthetic article generator + 200 committed fixtures"
```

> Why commit the JSON: the friend never runs this script. The JSONs are the deliverable seed. They're small (~1 KB each, ~200 KB total — fine to commit).

---

## Phase C — Kafka in compose

### Task 4: Add Kafka + Zookeeper to compose

**Files:**
- Modify: `docker-compose.yml` (append two services)

- [ ] **Step 1: Append Zookeeper service to `docker-compose.yml`**

Add inside `services:`, after `postgres-dwh`:

```yaml
  zookeeper:
    image: bitnami/zookeeper:3.9
    container_name: zookeeper
    environment:
      ALLOW_ANONYMOUS_LOGIN: "yes"
    ports:
      - "2181:2181"
    healthcheck:
      test: ["CMD-SHELL", "echo ruok | nc -w 2 localhost 2181 | grep -q imok"]
      interval: 10s
      timeout: 5s
      retries: 5
    mem_limit: 512m
    networks: [platform]
```

- [ ] **Step 2: Append Kafka service to `docker-compose.yml`**

```yaml
  kafka:
    image: bitnami/kafka:3.7
    container_name: kafka
    depends_on:
      zookeeper:
        condition: service_healthy
    environment:
      KAFKA_CFG_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_CFG_LISTENERS: INTERNAL://:9092,EXTERNAL://:9094
      KAFKA_CFG_ADVERTISED_LISTENERS: INTERNAL://kafka:9092,EXTERNAL://localhost:9094
      KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT
      KAFKA_CFG_INTER_BROKER_LISTENER_NAME: INTERNAL
      KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE: "true"
      ALLOW_PLAINTEXT_LISTENER: "yes"
    ports:
      - "9094:9094"
    healthcheck:
      test: ["CMD", "kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--list"]
      interval: 15s
      timeout: 10s
      retries: 10
    mem_limit: 1g
    networks: [platform]

  kafka-bootstrap:
    image: bitnami/kafka:3.7
    container_name: kafka-bootstrap
    depends_on:
      kafka:
        condition: service_healthy
    entrypoint: >
      /bin/bash -c "
      kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic ${KAFKA_TOPIC_ARTICLES_RAW} --partitions 3 --replication-factor 1 &&
      kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic ${KAFKA_TOPIC_PIPELINE_EVENTS} --partitions 1 --replication-factor 1 &&
      echo 'Topics ready.'
      "
    networks: [platform]
    restart: "no"
```

- [ ] **Step 3: Commit**

```bash
git add docker-compose.yml
git commit -m "feat(compose): add kafka + zookeeper with topic bootstrap"
```

---

## Phase D — Scrapers (shared lib first, then per-source)

### Task 5: Shared scraper module — article schema & Kafka producer

**Files:**
- Create: `scrapers/common/__init__.py`
- Create: `scrapers/common/article_schema.py`
- Create: `scrapers/common/kafka_producer.py`
- Create: `scrapers/common/tests/__init__.py`
- Create: `scrapers/common/tests/test_kafka_producer.py`
- Create: `scrapers/common/requirements.txt`

- [ ] **Step 1: Write `scrapers/common/requirements.txt`**

```
confluent-kafka==2.5.3
```

- [ ] **Step 2: Write `scrapers/common/__init__.py`**

```python
"""Shared scraper utilities (article schema, Kafka producer)."""
```

- [ ] **Step 3: Write `scrapers/common/article_schema.py`**

```python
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
```

- [ ] **Step 4: Write `scrapers/common/tests/test_kafka_producer.py`**

```python
import json
from unittest.mock import MagicMock

import pytest

from scrapers.common.kafka_producer import ArticleProducer


def test_producer_publishes_json_keyed_by_url_hash() -> None:
    fake_kafka = MagicMock()
    producer = ArticleProducer(broker="ignored", topic="articles.raw", _client=fake_kafka)

    record = {
        "article_id": "abc",
        "source": "hespress",
        "url": "https://example.com/a",
        "scraped_at": "2026-05-12T00:00:00+00:00",
        "raw_html": "<p>x</p>",
        "raw_title": "t",
        "raw_author": "a",
        "raw_date_text": "12 May 2026",
        "raw_category": "world",
        "raw_content": "body",
    }
    producer.send(record)
    producer.flush()

    fake_kafka.produce.assert_called_once()
    kwargs = fake_kafka.produce.call_args.kwargs
    assert kwargs["topic"] == "articles.raw"
    assert kwargs["key"] is not None and len(kwargs["key"]) == 64  # sha256 hex
    assert json.loads(kwargs["value"]) == record
    fake_kafka.flush.assert_called_once()


def test_producer_rejects_invalid_record() -> None:
    fake_kafka = MagicMock()
    producer = ArticleProducer(broker="ignored", topic="articles.raw", _client=fake_kafka)
    with pytest.raises(ValueError, match="missing fields"):
        producer.send({"article_id": "abc"})  # incomplete
    fake_kafka.produce.assert_not_called()


def test_producer_dedupes_within_session() -> None:
    fake_kafka = MagicMock()
    producer = ArticleProducer(broker="ignored", topic="articles.raw", _client=fake_kafka)
    record = {
        "article_id": "abc",
        "source": "hespress",
        "url": "https://example.com/a",
        "scraped_at": "2026-05-12T00:00:00+00:00",
        "raw_html": "<p>x</p>",
        "raw_title": "t",
        "raw_author": "a",
        "raw_date_text": "12 May 2026",
        "raw_category": "world",
        "raw_content": "body",
    }
    producer.send(record)
    producer.send(record)  # duplicate URL
    assert fake_kafka.produce.call_count == 1
```

- [ ] **Step 5: Run tests to verify they fail**

Run: `python -m pytest scrapers/common/tests/test_kafka_producer.py -q`
Expected: `ModuleNotFoundError: No module named 'scrapers.common.kafka_producer'`

- [ ] **Step 6: Write `scrapers/common/kafka_producer.py`**

```python
"""Thin wrapper around confluent-kafka Producer for ArticleRecord."""
from __future__ import annotations

import hashlib
import json
import logging
from typing import Protocol

from scrapers.common.article_schema import validate

log = logging.getLogger(__name__)


class _KafkaLike(Protocol):
    def produce(self, *, topic: str, key: bytes, value: bytes) -> None: ...
    def flush(self, timeout: float = 10.0) -> int: ...


def _default_client(broker: str) -> _KafkaLike:
    from confluent_kafka import Producer
    return Producer({"bootstrap.servers": broker, "linger.ms": 50})


class ArticleProducer:
    """Publishes ArticleRecord dicts to Kafka, keyed by sha256(url).

    Maintains a session-level set of already-emitted URL hashes to avoid
    re-publishing duplicates within a single scrape run. (Cross-run
    deduplication is the scraper's own SQLite job.)
    """

    def __init__(self, *, broker: str, topic: str, _client: _KafkaLike | None = None) -> None:
        self._topic = topic
        self._client = _client if _client is not None else _default_client(broker)
        self._seen_keys: set[str] = set()

    def send(self, record: dict) -> None:
        validate(record)
        key = hashlib.sha256(record["url"].encode("utf-8")).hexdigest()
        if key in self._seen_keys:
            log.debug("Skipping duplicate URL within session: %s", record["url"])
            return
        self._seen_keys.add(key)
        self._client.produce(
            topic=self._topic,
            key=key.encode("utf-8"),
            value=json.dumps(record, ensure_ascii=False).encode("utf-8"),
        )

    def flush(self) -> None:
        self._client.flush()
```

- [ ] **Step 7: Run tests to verify they pass**

Run: `python -m pytest scrapers/common/tests/test_kafka_producer.py -q`
Expected: 3 passed.

- [ ] **Step 8: Commit**

```bash
git add scrapers/common/
git commit -m "feat(scrapers): shared article schema + kafka producer with session dedupe"
```

---

### Task 6: Hespress scraper — parser only (offline, fixture-driven)

We build the scraper as a pure function first (HTML → list[ArticleRecord]), with committed HTML fixtures. The Flask wrapper comes in Task 7.

**Files:**
- Create: `scrapers/hespress/__init__.py`
- Create: `scrapers/hespress/scraper.py`
- Create: `scrapers/hespress/requirements.txt`
- Create: `scrapers/hespress/tests/__init__.py`
- Create: `scrapers/hespress/tests/test_scraper.py`
- Create: `scrapers/hespress/tests/fixtures/homepage.html`
- Create: `scrapers/hespress/tests/fixtures/article.html`

> **Important note about fixtures:** since this plan is written without browsing Hespress's actual HTML, the test fixtures below are **representative skeletons matching the CSS selectors used in `scraper.py`**. If the real Hespress HTML differs, both the fixture and the selectors in `scraper.py` get updated together in a follow-up task — the contract (what `parse_homepage` returns) stays the same. This is acceptable for an MVP whose primary load comes from the seed dataset.

- [ ] **Step 1: Write `scrapers/hespress/requirements.txt`**

```
flask==3.0.3
requests==2.32.3
beautifulsoup4==4.12.3
confluent-kafka==2.5.3
gunicorn==23.0.0
```

- [ ] **Step 2: Write `scrapers/hespress/tests/fixtures/homepage.html`**

```html
<!doctype html>
<html lang="fr"><head><title>Hespress</title></head>
<body>
<div class="cover-article">
  <a href="/politique/2026-05-12/article-one.html">Premier article du jour</a>
  <span class="cat">politique</span>
</div>
<div class="cover-article">
  <a href="/economie/2026-05-12/article-two.html">Deuxieme article</a>
  <span class="cat">economie</span>
</div>
</body></html>
```

- [ ] **Step 3: Write `scrapers/hespress/tests/fixtures/article.html`**

```html
<!doctype html>
<html lang="fr"><head><title>Premier article du jour</title></head>
<body>
<article>
  <h1 class="post-title">Premier article du jour</h1>
  <span class="author">Reporter FR 3</span>
  <time datetime="2026-05-12">12 mai 2026</time>
  <span class="cat">politique</span>
  <div class="article-content">
    <p>Le gouvernement annonce une nouvelle reforme.</p>
    <p>Les mesures concernent plusieurs secteurs.</p>
  </div>
</article>
</body></html>
```

- [ ] **Step 4: Write `scrapers/hespress/tests/test_scraper.py`**

```python
from pathlib import Path

from scrapers.hespress.scraper import parse_homepage, parse_article

FIXTURES = Path(__file__).parent / "fixtures"


def test_parse_homepage_returns_links_and_categories() -> None:
    html = (FIXTURES / "homepage.html").read_text(encoding="utf-8")
    links = parse_homepage(html, base_url="https://www.hespress.com")
    assert len(links) == 2
    first = links[0]
    assert first["url"] == "https://www.hespress.com/politique/2026-05-12/article-one.html"
    assert first["category"] == "politique"


def test_parse_article_extracts_required_fields() -> None:
    html = (FIXTURES / "article.html").read_text(encoding="utf-8")
    record = parse_article(
        html=html,
        url="https://www.hespress.com/politique/2026-05-12/article-one.html",
        category_hint="politique",
    )
    assert record["source"] == "hespress"
    assert record["raw_title"] == "Premier article du jour"
    assert record["raw_author"] == "Reporter FR 3"
    assert record["raw_date_text"] == "12 mai 2026"
    assert record["raw_category"] == "politique"
    assert "reforme" in record["raw_content"]
    assert record["raw_html"] == html
    assert record["url"] == "https://www.hespress.com/politique/2026-05-12/article-one.html"
    # article_id is a UUID, scraped_at is ISO-8601
    assert len(record["article_id"]) == 36
    assert record["scraped_at"].endswith("+00:00") or record["scraped_at"].endswith("Z")


def test_parse_article_handles_missing_author_gracefully() -> None:
    html = """
    <html><body><article>
      <h1 class="post-title">No author here</h1>
      <time datetime="2026-05-12">12 mai 2026</time>
      <div class="article-content"><p>Body text.</p></div>
    </article></body></html>
    """
    record = parse_article(html=html, url="https://x/a", category_hint="culture")
    assert record["raw_author"] == ""
    assert record["raw_title"] == "No author here"
```

- [ ] **Step 5: Write `scrapers/hespress/__init__.py`** (empty file)

```python
```

- [ ] **Step 6: Run tests to verify they fail**

Run: `python -m pytest scrapers/hespress/tests/test_scraper.py -q`
Expected: `ModuleNotFoundError: No module named 'scrapers.hespress.scraper'`

- [ ] **Step 7: Write `scrapers/hespress/scraper.py`**

```python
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
```

- [ ] **Step 8: Run tests to verify they pass**

Run: `python -m pytest scrapers/hespress/tests/test_scraper.py -q`
Expected: 3 passed.

- [ ] **Step 9: Commit**

```bash
git add scrapers/hespress/
git commit -m "feat(scraper-hespress): parser with HTML fixtures (no I/O)"
```

---

### Task 7: Hespress scraper — Flask `/scrape` endpoint

**Files:**
- Create: `scrapers/hespress/app.py`
- Create: `scrapers/hespress/Dockerfile`
- Modify: `scrapers/hespress/tests/test_app.py` (new)

- [ ] **Step 1: Write `scrapers/hespress/tests/test_app.py`**

```python
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from scrapers.hespress.app import create_app

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def homepage_html() -> str:
    return (FIXTURES / "homepage.html").read_text(encoding="utf-8")


@pytest.fixture
def article_html() -> str:
    return (FIXTURES / "article.html").read_text(encoding="utf-8")


def test_scrape_endpoint_returns_counts(homepage_html, article_html):
    producer = MagicMock()

    def fake_fetch(url: str) -> str:
        return homepage_html if url.endswith("/") or url == "https://www.hespress.com" else article_html

    app = create_app(producer=producer, fetch=fake_fetch)
    client = app.test_client()
    res = client.post("/scrape")

    assert res.status_code == 200
    body = res.get_json()
    assert body["scraped"] == 2
    assert body["errors"] == 0
    assert producer.send.call_count == 2
    producer.flush.assert_called_once()


def test_scrape_endpoint_handles_article_fetch_error(homepage_html):
    producer = MagicMock()
    fetch_calls = []

    def flaky_fetch(url: str) -> str:
        fetch_calls.append(url)
        if "article-one" in url:
            raise RuntimeError("network down")
        if url.endswith("/") or url == "https://www.hespress.com":
            return homepage_html
        # second article succeeds with a minimal page
        return "<html><body><article><h1 class='post-title'>OK</h1>"\
               "<div class='article-content'><p>x</p></div></article></body></html>"

    app = create_app(producer=producer, fetch=flaky_fetch)
    res = app.test_client().post("/scrape")

    body = res.get_json()
    assert body["scraped"] == 1
    assert body["errors"] == 1
    assert producer.send.call_count == 1


def test_health_endpoint_returns_ok():
    app = create_app(producer=MagicMock(), fetch=lambda _u: "")
    res = app.test_client().get("/health")
    assert res.status_code == 200
    assert res.get_json() == {"status": "ok"}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `python -m pytest scrapers/hespress/tests/test_app.py -q`
Expected: ImportError for `scrapers.hespress.app`.

- [ ] **Step 3: Write `scrapers/hespress/app.py`**

```python
"""Flask app exposing /scrape and /health for the Hespress scraper."""
from __future__ import annotations

import logging
import os
import time
from typing import Callable

import requests
from flask import Flask, jsonify

from scrapers.common.kafka_producer import ArticleProducer
from scrapers.hespress.scraper import parse_article, parse_homepage

log = logging.getLogger(__name__)

HOMEPAGE_URL = "https://www.hespress.com"
DEFAULT_USER_AGENT = "NewsScraper/1.0 (educational project)"


def _http_fetch(url: str) -> str:
    headers = {"User-Agent": os.environ.get("SCRAPE_USER_AGENT", DEFAULT_USER_AGENT)}
    resp = requests.get(url, headers=headers, timeout=15)
    resp.raise_for_status()
    return resp.text


def create_app(
    *,
    producer: ArticleProducer | None = None,
    fetch: Callable[[str], str] | None = None,
) -> Flask:
    app = Flask(__name__)
    fetcher = fetch if fetch is not None else _http_fetch

    if producer is None:
        producer = ArticleProducer(
            broker=os.environ.get("KAFKA_BROKER", "kafka:9092"),
            topic=os.environ.get("KAFKA_TOPIC_ARTICLES_RAW", "articles.raw"),
        )

    rate_limit_rps = float(os.environ.get("SCRAPE_RATE_LIMIT_RPS", "1"))
    sleep_between = 1.0 / rate_limit_rps if rate_limit_rps > 0 else 0.0

    @app.get("/health")
    def health():
        return jsonify(status="ok")

    @app.post("/scrape")
    def scrape():
        scraped, errors = 0, 0
        try:
            homepage = fetcher(HOMEPAGE_URL)
        except Exception as exc:
            log.exception("Failed to fetch homepage: %s", exc)
            return jsonify(scraped=0, errors=1, detail=str(exc)), 502

        links = parse_homepage(homepage, base_url=HOMEPAGE_URL)
        for link in links:
            try:
                page = fetcher(link["url"])
                record = parse_article(html=page, url=link["url"], category_hint=link["category"])
                producer.send(record)
                scraped += 1
            except Exception as exc:
                log.warning("Article scrape failed: %s (%s)", link["url"], exc)
                errors += 1
            time.sleep(sleep_between)

        producer.flush()
        return jsonify(scraped=scraped, errors=errors)

    return app


app = create_app() if os.environ.get("FLASK_AUTO_INIT") == "1" else None
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `python -m pytest scrapers/hespress/tests/test_app.py -q`
Expected: 3 passed.

- [ ] **Step 5: Write `scrapers/hespress/Dockerfile`**

```dockerfile
FROM python:3.11-slim
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*

COPY scrapers/common/requirements.txt /tmp/common.txt
COPY scrapers/hespress/requirements.txt /tmp/hespress.txt
RUN pip install --no-cache-dir -r /tmp/common.txt -r /tmp/hespress.txt

COPY scrapers/common /app/scrapers/common
COPY scrapers/hespress /app/scrapers/hespress

ENV PYTHONPATH=/app
ENV FLASK_AUTO_INIT=1

EXPOSE 80
HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
  CMD curl -fsS http://localhost/health || exit 1

CMD ["gunicorn", "-w", "1", "-b", "0.0.0.0:80", "scrapers.hespress.app:app"]
```

- [ ] **Step 6: Append `scraper-hespress` service to `docker-compose.yml`**

```yaml
  scraper-hespress:
    build:
      context: .
      dockerfile: scrapers/hespress/Dockerfile
    image: news-platform/scraper-hespress:latest
    container_name: scraper-hespress
    depends_on:
      kafka:
        condition: service_healthy
    environment:
      KAFKA_BROKER: ${KAFKA_BROKER}
      KAFKA_TOPIC_ARTICLES_RAW: ${KAFKA_TOPIC_ARTICLES_RAW}
      SCRAPE_RATE_LIMIT_RPS: ${SCRAPE_RATE_LIMIT_RPS}
      SCRAPE_USER_AGENT: ${SCRAPE_USER_AGENT}
    ports:
      - "8001:80"
    healthcheck:
      test: ["CMD", "curl", "-fsS", "http://localhost/health"]
      interval: 30s
      timeout: 5s
      retries: 3
    mem_limit: 256m
    networks: [platform]
```

- [ ] **Step 7: Commit**

```bash
git add scrapers/hespress/app.py scrapers/hespress/Dockerfile scrapers/hespress/tests/test_app.py docker-compose.yml
git commit -m "feat(scraper-hespress): flask /scrape endpoint + dockerfile + compose"
```

---

### Task 8: BBC scraper (mirror of Task 6 + 7)

The BBC scraper is structurally identical: parser → Flask app → Dockerfile → compose service. The selectors differ (BBC HTML), but the contract is the same.

**Files:**
- Create: `scrapers/bbc/__init__.py`
- Create: `scrapers/bbc/scraper.py`
- Create: `scrapers/bbc/app.py`
- Create: `scrapers/bbc/requirements.txt`
- Create: `scrapers/bbc/Dockerfile`
- Create: `scrapers/bbc/tests/__init__.py`
- Create: `scrapers/bbc/tests/test_scraper.py`
- Create: `scrapers/bbc/tests/test_app.py`
- Create: `scrapers/bbc/tests/fixtures/homepage.html`
- Create: `scrapers/bbc/tests/fixtures/article.html`
- Modify: `docker-compose.yml`

- [ ] **Step 1: Write `scrapers/bbc/requirements.txt`** (same as hespress)

```
flask==3.0.3
requests==2.32.3
beautifulsoup4==4.12.3
confluent-kafka==2.5.3
gunicorn==23.0.0
```

- [ ] **Step 2: Write `scrapers/bbc/tests/fixtures/homepage.html`**

```html
<!doctype html>
<html lang="en"><head><title>BBC News</title></head>
<body>
<a class="gs-c-promo-heading" href="/news/world/article-aaa">Top world story</a>
<a class="gs-c-promo-heading" href="/news/business/article-bbb">Markets update</a>
</body></html>
```

- [ ] **Step 3: Write `scrapers/bbc/tests/fixtures/article.html`**

```html
<!doctype html>
<html lang="en"><head><title>Top world story</title></head>
<body>
<article>
  <h1 id="main-heading">Top world story</h1>
  <span data-testid="byline-name">EN Reporter 7</span>
  <time data-testid="timestamp" datetime="2026-05-12">12 May 2026</time>
  <div data-component="text-block">
    <p>The government announced a policy decision today.</p>
    <p>Markets reacted positively to the news.</p>
  </div>
</article>
</body></html>
```

- [ ] **Step 4: Write `scrapers/bbc/__init__.py`** (empty)

```python
```

- [ ] **Step 5: Write `scrapers/bbc/tests/test_scraper.py`**

```python
from pathlib import Path

from scrapers.bbc.scraper import parse_homepage, parse_article

FIXTURES = Path(__file__).parent / "fixtures"


def test_parse_homepage_returns_links() -> None:
    html = (FIXTURES / "homepage.html").read_text(encoding="utf-8")
    links = parse_homepage(html, base_url="https://www.bbc.com")
    assert len(links) == 2
    assert links[0]["url"] == "https://www.bbc.com/news/world/article-aaa"
    assert links[0]["category"] == "world"  # derived from URL path


def test_parse_article_extracts_required_fields() -> None:
    html = (FIXTURES / "article.html").read_text(encoding="utf-8")
    record = parse_article(
        html=html,
        url="https://www.bbc.com/news/world/article-aaa",
        category_hint="world",
    )
    assert record["source"] == "bbc"
    assert record["raw_title"] == "Top world story"
    assert record["raw_author"] == "EN Reporter 7"
    assert record["raw_date_text"] == "12 May 2026"
    assert record["raw_category"] == "world"
    assert "policy decision" in record["raw_content"]
```

- [ ] **Step 6: Run tests to verify they fail**

Run: `python -m pytest scrapers/bbc/tests/test_scraper.py -q`
Expected: ImportError.

- [ ] **Step 7: Write `scrapers/bbc/scraper.py`**

```python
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
```

- [ ] **Step 8: Run tests to verify they pass**

Run: `python -m pytest scrapers/bbc/tests/test_scraper.py -q`
Expected: 2 passed.

- [ ] **Step 9: Write `scrapers/bbc/tests/test_app.py`**

```python
from pathlib import Path
from unittest.mock import MagicMock

from scrapers.bbc.app import create_app, HOMEPAGE_URL

FIXTURES = Path(__file__).parent / "fixtures"


def test_scrape_endpoint_returns_counts():
    homepage = (FIXTURES / "homepage.html").read_text(encoding="utf-8")
    article = (FIXTURES / "article.html").read_text(encoding="utf-8")
    producer = MagicMock()

    def fake_fetch(url: str) -> str:
        return homepage if url == HOMEPAGE_URL else article

    app = create_app(producer=producer, fetch=fake_fetch)
    res = app.test_client().post("/scrape")
    assert res.status_code == 200
    body = res.get_json()
    assert body["scraped"] == 2
    assert body["errors"] == 0


def test_health_endpoint_returns_ok():
    app = create_app(producer=MagicMock(), fetch=lambda _u: "")
    res = app.test_client().get("/health")
    assert res.get_json() == {"status": "ok"}
```

- [ ] **Step 10: Write `scrapers/bbc/app.py`**

```python
"""Flask app exposing /scrape and /health for the BBC scraper."""
from __future__ import annotations

import logging
import os
import time
from typing import Callable

import requests
from flask import Flask, jsonify

from scrapers.bbc.scraper import parse_article, parse_homepage
from scrapers.common.kafka_producer import ArticleProducer

log = logging.getLogger(__name__)

HOMEPAGE_URL = "https://www.bbc.com/news"
DEFAULT_USER_AGENT = "NewsScraper/1.0 (educational project)"


def _http_fetch(url: str) -> str:
    headers = {"User-Agent": os.environ.get("SCRAPE_USER_AGENT", DEFAULT_USER_AGENT)}
    resp = requests.get(url, headers=headers, timeout=15)
    resp.raise_for_status()
    return resp.text


def create_app(
    *,
    producer: ArticleProducer | None = None,
    fetch: Callable[[str], str] | None = None,
) -> Flask:
    app = Flask(__name__)
    fetcher = fetch if fetch is not None else _http_fetch

    if producer is None:
        producer = ArticleProducer(
            broker=os.environ.get("KAFKA_BROKER", "kafka:9092"),
            topic=os.environ.get("KAFKA_TOPIC_ARTICLES_RAW", "articles.raw"),
        )

    rate_limit_rps = float(os.environ.get("SCRAPE_RATE_LIMIT_RPS", "1"))
    sleep_between = 1.0 / rate_limit_rps if rate_limit_rps > 0 else 0.0

    @app.get("/health")
    def health():
        return jsonify(status="ok")

    @app.post("/scrape")
    def scrape():
        scraped, errors = 0, 0
        try:
            homepage = fetcher(HOMEPAGE_URL)
        except Exception as exc:
            log.exception("Failed to fetch homepage: %s", exc)
            return jsonify(scraped=0, errors=1, detail=str(exc)), 502

        for link in parse_homepage(homepage, base_url="https://www.bbc.com"):
            try:
                page = fetcher(link["url"])
                record = parse_article(html=page, url=link["url"], category_hint=link["category"])
                producer.send(record)
                scraped += 1
            except Exception as exc:
                log.warning("Article scrape failed: %s (%s)", link["url"], exc)
                errors += 1
            time.sleep(sleep_between)

        producer.flush()
        return jsonify(scraped=scraped, errors=errors)

    return app


app = create_app() if os.environ.get("FLASK_AUTO_INIT") == "1" else None
```

- [ ] **Step 11: Run tests to verify they pass**

Run: `python -m pytest scrapers/bbc/tests/ -q`
Expected: 4 passed.

- [ ] **Step 12: Write `scrapers/bbc/Dockerfile`**

```dockerfile
FROM python:3.11-slim
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*

COPY scrapers/common/requirements.txt /tmp/common.txt
COPY scrapers/bbc/requirements.txt /tmp/bbc.txt
RUN pip install --no-cache-dir -r /tmp/common.txt -r /tmp/bbc.txt

COPY scrapers/common /app/scrapers/common
COPY scrapers/bbc /app/scrapers/bbc

ENV PYTHONPATH=/app
ENV FLASK_AUTO_INIT=1

EXPOSE 80
HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
  CMD curl -fsS http://localhost/health || exit 1

CMD ["gunicorn", "-w", "1", "-b", "0.0.0.0:80", "scrapers.bbc.app:app"]
```

- [ ] **Step 13: Append `scraper-bbc` service to `docker-compose.yml`**

```yaml
  scraper-bbc:
    build:
      context: .
      dockerfile: scrapers/bbc/Dockerfile
    image: news-platform/scraper-bbc:latest
    container_name: scraper-bbc
    depends_on:
      kafka:
        condition: service_healthy
    environment:
      KAFKA_BROKER: ${KAFKA_BROKER}
      KAFKA_TOPIC_ARTICLES_RAW: ${KAFKA_TOPIC_ARTICLES_RAW}
      SCRAPE_RATE_LIMIT_RPS: ${SCRAPE_RATE_LIMIT_RPS}
      SCRAPE_USER_AGENT: ${SCRAPE_USER_AGENT}
    ports:
      - "8002:80"
    healthcheck:
      test: ["CMD", "curl", "-fsS", "http://localhost/health"]
      interval: 30s
      timeout: 5s
      retries: 3
    mem_limit: 256m
    networks: [platform]
```

- [ ] **Step 14: Commit**

```bash
git add scrapers/bbc/ docker-compose.yml
git commit -m "feat(scraper-bbc): parser, flask app, dockerfile, compose service"
```

---

## Phase E — Stream writer (Kafka → MinIO Bronze)

### Task 9: stream-writer service

**Files:**
- Create: `stream_writer/__init__.py`
- Create: `stream_writer/main.py`
- Create: `stream_writer/requirements.txt`
- Create: `stream_writer/Dockerfile`
- Create: `stream_writer/tests/__init__.py`
- Create: `stream_writer/tests/test_main.py`
- Modify: `docker-compose.yml`

- [ ] **Step 1: Write `stream_writer/requirements.txt`**

```
confluent-kafka==2.5.3
boto3==1.35.36
```

- [ ] **Step 2: Write `stream_writer/__init__.py`** (empty)

```python
```

- [ ] **Step 3: Write `stream_writer/tests/test_main.py`**

```python
import json
from unittest.mock import MagicMock

from stream_writer.main import BronzeWriter


def test_writer_uploads_one_object_per_message():
    s3 = MagicMock()
    writer = BronzeWriter(s3=s3, bucket="bronze")

    record = {
        "article_id": "11111111-1111-1111-1111-111111111111",
        "source": "hespress",
        "url": "https://x/y",
        "scraped_at": "2026-05-12T08:00:00+00:00",
        "raw_html": "<p>x</p>",
        "raw_title": "t",
        "raw_author": "a",
        "raw_date_text": "12 May 2026",
        "raw_category": "world",
        "raw_content": "body",
    }
    writer.write(json.dumps(record).encode("utf-8"))

    s3.put_object.assert_called_once()
    call = s3.put_object.call_args.kwargs
    assert call["Bucket"] == "bronze"
    assert call["Key"] == (
        "streaming/source=hespress/dt=2026-05-12/"
        "11111111-1111-1111-1111-111111111111.json"
    )
    assert json.loads(call["Body"]) == record


def test_writer_rejects_invalid_json_payload():
    s3 = MagicMock()
    writer = BronzeWriter(s3=s3, bucket="bronze")
    # Should swallow and log; not raise — at-least-once semantics require commit eventually,
    # but invalid messages get parked rather than crashing the consumer.
    writer.write(b"{ not valid json")
    s3.put_object.assert_not_called()


def test_writer_rejects_record_without_required_fields():
    s3 = MagicMock()
    writer = BronzeWriter(s3=s3, bucket="bronze")
    writer.write(json.dumps({"article_id": "x"}).encode("utf-8"))
    s3.put_object.assert_not_called()
```

- [ ] **Step 4: Run test to verify it fails**

Run: `python -m pytest stream_writer/tests/ -q`
Expected: ImportError.

- [ ] **Step 5: Write `stream_writer/main.py`**

```python
"""Kafka → MinIO Bronze writer.

Subscribes to articles.raw, writes each message as one JSON object to MinIO
under streaming/source=<src>/dt=<YYYY-MM-DD>/<article_id>.json.
"""
from __future__ import annotations

import json
import logging
import os
import signal
import sys
from typing import Any

import boto3
from botocore.client import Config
from confluent_kafka import Consumer

from scrapers.common.article_schema import REQUIRED_FIELDS

log = logging.getLogger("stream_writer")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


class BronzeWriter:
    def __init__(self, *, s3: Any, bucket: str) -> None:
        self._s3 = s3
        self._bucket = bucket

    def write(self, raw_value: bytes) -> bool:
        """Return True if the message was successfully written."""
        try:
            record = json.loads(raw_value)
        except json.JSONDecodeError as exc:
            log.warning("Dropping invalid JSON: %s (head=%r)", exc, raw_value[:60])
            return False

        missing = REQUIRED_FIELDS - record.keys()
        if missing:
            log.warning("Dropping record with missing fields: %s", sorted(missing))
            return False

        dt = record["scraped_at"][:10]
        key = f"streaming/source={record['source']}/dt={dt}/{record['article_id']}.json"
        self._s3.put_object(
            Bucket=self._bucket,
            Key=key,
            Body=json.dumps(record, ensure_ascii=False).encode("utf-8"),
            ContentType="application/json",
        )
        return True


def _build_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.environ["MINIO_ROOT_USER"],
        aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
        config=Config(signature_version="s3v4"),
    )


def _build_consumer() -> Consumer:
    return Consumer({
        "bootstrap.servers": os.environ.get("KAFKA_BROKER", "kafka:9092"),
        "group.id": "bronze-writer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })


def run() -> int:
    bucket = os.environ.get("MINIO_BUCKET_BRONZE", "bronze")
    topic = os.environ.get("KAFKA_TOPIC_ARTICLES_RAW", "articles.raw")
    writer = BronzeWriter(s3=_build_s3_client(), bucket=bucket)

    consumer = _build_consumer()
    consumer.subscribe([topic])

    running = True

    def _stop(signum, frame):
        nonlocal running
        running = False
        log.info("Received signal %s, shutting down...", signum)

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    written = 0
    log.info("Subscribed to topic=%s, writing to bucket=%s", topic, bucket)
    try:
        while running:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                log.warning("Kafka error: %s", msg.error())
                continue
            if writer.write(msg.value()):
                written += 1
            consumer.commit(message=msg, asynchronous=False)
            if written % 50 == 0 and written > 0:
                log.info("Total written: %d", written)
    finally:
        consumer.close()
        log.info("Shut down. Total written: %d", written)
    return 0


if __name__ == "__main__":
    sys.exit(run())
```

- [ ] **Step 6: Run tests to verify they pass**

Run: `python -m pytest stream_writer/tests/ -q`
Expected: 3 passed.

- [ ] **Step 7: Write `stream_writer/Dockerfile`**

```dockerfile
FROM python:3.11-slim
WORKDIR /app

COPY scrapers/common/requirements.txt /tmp/common.txt
COPY stream_writer/requirements.txt /tmp/sw.txt
RUN pip install --no-cache-dir -r /tmp/common.txt -r /tmp/sw.txt

COPY scrapers/common /app/scrapers/common
COPY stream_writer /app/stream_writer

ENV PYTHONPATH=/app

CMD ["python", "-m", "stream_writer.main"]
```

- [ ] **Step 8: Append `stream-writer` service to `docker-compose.yml`**

```yaml
  stream-writer:
    build:
      context: .
      dockerfile: stream_writer/Dockerfile
    image: news-platform/stream-writer:latest
    container_name: stream-writer
    depends_on:
      kafka:
        condition: service_healthy
      minio:
        condition: service_healthy
      minio-bootstrap:
        condition: service_completed_successfully
    environment:
      KAFKA_BROKER: ${KAFKA_BROKER}
      KAFKA_TOPIC_ARTICLES_RAW: ${KAFKA_TOPIC_ARTICLES_RAW}
      MINIO_ENDPOINT: ${MINIO_ENDPOINT}
      MINIO_ROOT_USER: ${MINIO_ROOT_USER}
      MINIO_ROOT_PASSWORD: ${MINIO_ROOT_PASSWORD}
      MINIO_BUCKET_BRONZE: ${MINIO_BUCKET_BRONZE}
    mem_limit: 384m
    networks: [platform]
    restart: unless-stopped
```

- [ ] **Step 9: Commit**

```bash
git add stream_writer/ docker-compose.yml
git commit -m "feat(stream-writer): kafka consumer → minio bronze writer with idempotent keys"
```

---

## Phase F — End-to-end integration test

### Task 10: Integration smoke test for Phase 1

This test boots the actual compose stack, posts to a scraper's `/scrape` endpoint with a mocked homepage/article (via a tiny mock-server sidecar — too heavy here), or, more practically, **bypasses the scrapers and pushes 3 fake articles directly to Kafka**, then verifies they land in MinIO Bronze. The scraper code itself is already covered by unit tests.

**Files:**
- Create: `tests/integration/__init__.py`
- Create: `tests/integration/conftest.py`
- Create: `tests/integration/test_phase1_ingestion.py`
- Create: `tests/integration/requirements.txt`

- [ ] **Step 1: Write `tests/integration/requirements.txt`**

```
pytest==8.3.3
confluent-kafka==2.5.3
boto3==1.35.36
```

- [ ] **Step 2: Write `tests/integration/__init__.py`** (empty)

```python
```

- [ ] **Step 3: Write `tests/integration/conftest.py`**

```python
import os
import time

import pytest


def _kafka_ready(broker: str, timeout: float = 30.0) -> bool:
    from confluent_kafka.admin import AdminClient
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            md = AdminClient({"bootstrap.servers": broker}).list_topics(timeout=5)
            if md.topics is not None:
                return True
        except Exception:
            time.sleep(2)
    return False


def _s3_ready(endpoint: str, key: str, secret: str, bucket: str, timeout: float = 30.0) -> bool:
    import boto3
    from botocore.client import Config
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            s3 = boto3.client(
                "s3", endpoint_url=endpoint,
                aws_access_key_id=key, aws_secret_access_key=secret,
                config=Config(signature_version="s3v4"),
            )
            s3.head_bucket(Bucket=bucket)
            return True
        except Exception:
            time.sleep(2)
    return False


@pytest.fixture(scope="session")
def kafka_broker() -> str:
    return os.environ.get("INTEGRATION_KAFKA", "localhost:9094")


@pytest.fixture(scope="session")
def s3_config() -> dict:
    return {
        "endpoint": os.environ.get("INTEGRATION_S3", "http://localhost:9000"),
        "key": os.environ.get("MINIO_ROOT_USER", "admin"),
        "secret": os.environ.get("MINIO_ROOT_PASSWORD", "changeme123"),
        "bucket": os.environ.get("MINIO_BUCKET_BRONZE", "bronze"),
    }


@pytest.fixture(scope="session", autouse=True)
def services_ready(kafka_broker, s3_config):
    if not _kafka_ready(kafka_broker):
        pytest.skip("Kafka not reachable; run `make up` first.")
    if not _s3_ready(s3_config["endpoint"], s3_config["key"], s3_config["secret"], s3_config["bucket"]):
        pytest.skip("MinIO not reachable; run `make up` first.")
```

- [ ] **Step 4: Write `tests/integration/test_phase1_ingestion.py`**

```python
"""End-to-end Phase 1 smoke test.

Requires `make up` to have been run first. The test:
  1. Publishes 3 article messages directly to Kafka `articles.raw`.
  2. Waits up to 30s for the stream-writer to land 3 JSON objects under
     bronze/streaming/source=*/dt=*/*.json
  3. Cleans up the objects it created.
"""
import json
import time
import uuid
from datetime import datetime, timezone

import boto3
import pytest
from botocore.client import Config
from confluent_kafka import Producer

pytestmark = pytest.mark.integration


def _make_record(source: str, suffix: str) -> dict:
    return {
        "article_id": str(uuid.uuid4()),
        "source": source,
        "url": f"https://test.example/{source}/{suffix}",
        "scraped_at": datetime.now(timezone.utc).isoformat(),
        "raw_html": "<p>integration</p>",
        "raw_title": f"smoke {suffix}",
        "raw_author": "tester",
        "raw_date_text": "12 May 2026",
        "raw_category": "test",
        "raw_content": "body",
    }


def test_articles_land_in_bronze(kafka_broker, s3_config):
    records = [_make_record("hespress", "a"), _make_record("hespress", "b"), _make_record("bbc", "c")]

    producer = Producer({"bootstrap.servers": kafka_broker})
    for rec in records:
        producer.produce(
            topic="articles.raw",
            key=rec["article_id"].encode(),
            value=json.dumps(rec).encode("utf-8"),
        )
    producer.flush(10)

    s3 = boto3.client(
        "s3", endpoint_url=s3_config["endpoint"],
        aws_access_key_id=s3_config["key"], aws_secret_access_key=s3_config["secret"],
        config=Config(signature_version="s3v4"),
    )

    expected_keys = {
        f"streaming/source={r['source']}/dt={r['scraped_at'][:10]}/{r['article_id']}.json"
        for r in records
    }

    deadline = time.time() + 30
    found: set[str] = set()
    while time.time() < deadline and not expected_keys.issubset(found):
        for key in expected_keys - found:
            try:
                s3.head_object(Bucket=s3_config["bucket"], Key=key)
                found.add(key)
            except Exception:
                pass
        time.sleep(1)

    try:
        assert expected_keys.issubset(found), f"Missing: {expected_keys - found}"
    finally:
        for key in found:
            s3.delete_object(Bucket=s3_config["bucket"], Key=key)
```

- [ ] **Step 5: Run the smoke test (requires Docker up)**

```bash
cp .env.example .env
docker compose up -d
# Wait ~60s for healthchecks to settle
python -m pip install -r tests/integration/requirements.txt
python -m pytest tests/integration/ -q
```

Expected: 1 passed (after services are healthy).

> **If you can't run Docker here:** the friend (or CI) runs `make smoke` after `make up`. Leave a TODO comment in `tests/integration/test_phase1_ingestion.py`? **No** — this comment is for the plan reader, not the code. Do not add it to the test file.

- [ ] **Step 6: Commit**

```bash
git add tests/integration/
git commit -m "test(integration): phase 1 smoke — articles flow kafka → minio bronze"
```

---

## Phase G — Wire up `make seed` for the friend's first-run experience

### Task 11: Verify the seed flow end-to-end

The `make seed` target was defined back in Task 1 but never exercised. Now we verify it works with the running stack.

- [ ] **Step 1: With the stack running, run seed**

```bash
docker compose up -d
# Generate (one-time; commits the JSONs)
python seed_data/_generate.py --count 200 --out seed_data/articles --seed 42
# Upload to MinIO
export $(grep -v '^#' .env | xargs)
export MINIO_ENDPOINT=http://localhost:9000
python seed_data/_generate.py --upload-only --src seed_data/articles
```

Expected output: `Uploaded 200 article(s) to MinIO bronze bucket.`

- [ ] **Step 2: Verify in MinIO console**

Browse to http://localhost:9001 → `bronze` bucket → drill into `streaming/source=hespress/dt=*/*.json` and `streaming/source=bbc/dt=*/*.json`. Expect ~100 files per source.

- [ ] **Step 3: Fix the `make seed` target so `MINIO_ENDPOINT` resolves to localhost from the host**

The compose service uses `http://minio:9000` (internal), but `make seed` runs on the host and needs `http://localhost:9000`. Edit the Makefile target to set it explicitly:

Replace the `seed:` target in `Makefile` with:

```makefile
seed:
	@if [ ! -d seed_data/articles ] || [ -z "$$(ls -A seed_data/articles 2>/dev/null)" ]; then \
		echo "Generating seed articles..."; \
		python seed_data/_generate.py --count 200 --out seed_data/articles --seed 42; \
	fi
	@echo "Uploading to MinIO..."
	@MINIO_ENDPOINT=http://localhost:9000 \
	 MINIO_ROOT_USER=$$(grep ^MINIO_ROOT_USER .env | cut -d= -f2) \
	 MINIO_ROOT_PASSWORD=$$(grep ^MINIO_ROOT_PASSWORD .env | cut -d= -f2) \
	 MINIO_BUCKET_BRONZE=$$(grep ^MINIO_BUCKET_BRONZE .env | cut -d= -f2) \
	 python seed_data/_generate.py --upload-only --src seed_data/articles
	@echo "Seed complete."
```

- [ ] **Step 4: Run `make seed` end-to-end to confirm**

```bash
make seed
```

Expected: `Uploaded 200 article(s) to MinIO bronze bucket.` followed by `Seed complete.`

- [ ] **Step 5: Commit**

```bash
git add Makefile
git commit -m "fix(seed): resolve MINIO_ENDPOINT to host port for make seed"
```

---

## Phase H — Phase 1 wrap-up

### Task 12: Update README with Phase 1 status

**Files:**
- Modify: `README.md`

- [ ] **Step 1: Replace `README.md` body**

```markdown
# News Media Big Data Platform

A Lambda-architecture pipeline scraping Hespress (FR) and BBC News (EN), processing
articles through a Medallion lake (Bronze/Silver/Gold) and visualizing trends.

Design: [docs/superpowers/specs/2026-05-12-news-platform-design.md](docs/superpowers/specs/2026-05-12-news-platform-design.md)

## Quick start (Phase 1 — ingestion only)

```bash
cp .env.example .env
make up        # boots minio, postgres, kafka, zookeeper, both scrapers, stream-writer
make seed      # uploads 200 synthetic articles to MinIO bronze
```

Open:
- MinIO console: http://localhost:9001  (admin / from `.env`)
- Scraper-Hespress health: http://localhost:8001/health
- Scraper-BBC health: http://localhost:8002/health

Trigger a live scrape manually (until NiFi is in place):
```bash
curl -X POST http://localhost:8001/scrape
curl -X POST http://localhost:8002/scrape
```

## Verifying the ingestion path

After `make up && make seed`:
1. Browse MinIO `bronze` bucket → expect ~200 JSON files under `streaming/source=*/dt=*/`.
2. Run `make smoke` → expect `1 passed`.

## Roadmap

- **Phase 1 (current):** Ingestion — MinIO, Postgres, Kafka, scrapers, stream-writer, seed.
- **Phase 2 (next):** Processing & Quality — Spark, Bronze→Silver→Gold, Great Expectations, Gold→Postgres.
- **Phase 3 (last):** Orchestration & Viz — NiFi flows, Superset dashboards, full docs (catalog, lineage, runbook), final smoke.

## Tear down

- `make down` — stop services, keep data.
- `make clean` — **destructive**: removes all volumes.
```

- [ ] **Step 2: Commit**

```bash
git add README.md
git commit -m "docs(readme): phase 1 status and verification steps"
```

---

## Definition of done (Phase 1)

- [ ] `docker compose up -d` brings up: zookeeper, kafka, kafka-bootstrap, minio, minio-bootstrap, postgres-dwh, scraper-hespress, scraper-bbc, stream-writer — all healthy / completed-OK.
- [ ] `make seed` uploads 200 article JSONs to `minio://bronze/streaming/source=*/dt=*/`.
- [ ] `curl -X POST http://localhost:8001/scrape` and `:8002/scrape` return `{"scraped": N, "errors": M}` (N may be 0 if the live sites refuse the request — that's acceptable; seed data is the demo path).
- [ ] `make test` passes all unit tests (scrapers + stream-writer + seed generator).
- [ ] `make smoke` passes when the stack is up.
- [ ] All commits are on `master`, no uncommitted changes.

---

## Self-review notes

- **Spec coverage check:**
  - Bronze schema (§4.1) → seed generator + scrapers emit the documented dict shape via `ArticleRecord` TypedDict; verified by `test_generated_records_have_required_fields`.
  - Ingestion §5.1 (scraper /scrape endpoint, rate limiting, dedupe) → Tasks 6–8 (rate-limit via `SCRAPE_RATE_LIMIT_RPS`, session-level URL dedupe in `ArticleProducer`). Cross-session dedupe via SQLite was specified in the design but deferred — flagged below.
  - Stream writer §5.2 → Task 9 (poll, JSON write, manual commit). Heartbeat to `pipeline.events` is **deferred to Phase 2** (Spark batch DAG also emits to that topic; consolidating both gives a single Phase 2 task).
  - Compose §3.1 → all Phase 1 services present with `mem_limit` and `healthcheck`.
- **Deferred to later phases (deliberate, not gaps):**
  - SQLite cross-session dedupe in scrapers — value is low while seed data is the demo path; the `ArticleProducer` already dedupes within a single scrape, and Phase 2's Silver MERGE handles URL deduplication at the lake level. Add in Phase 3 if real scrapes prove noisy.
  - `pipeline.events` heartbeats from stream-writer and batch DAG → Phase 2 (paired with the Spark DAG that also publishes there).
  - NiFi triggering scrapes → Phase 3.
- **Placeholder scan:** no TBDs, no "add error handling" steps without code, all tests include full bodies.
- **Type consistency:** `ArticleRecord` (TypedDict) and `REQUIRED_FIELDS` (frozenset) are used identically in `scrapers/common/article_schema.py`, the seed generator, and the stream-writer validator.

---
