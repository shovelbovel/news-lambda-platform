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
