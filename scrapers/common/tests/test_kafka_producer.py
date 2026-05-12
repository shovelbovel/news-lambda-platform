import json
from unittest.mock import MagicMock

import pytest

from scrapers.common.kafka_producer import ArticleProducer


def test_producer_publishes_json_keyed_by_url_hash() -> None:
    import hashlib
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
    call = fake_kafka.produce.call_args
    # topic is now passed positionally
    assert call.args == ("articles.raw",)
    expected_key = hashlib.sha256(record["url"].encode("utf-8")).hexdigest().encode("utf-8")
    assert call.kwargs["key"] == expected_key
    assert json.loads(call.kwargs["value"]) == record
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
