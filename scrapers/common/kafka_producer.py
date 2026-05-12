"""Thin wrapper around confluent-kafka Producer for ArticleRecord."""
from __future__ import annotations

import hashlib
import json
import logging
from typing import Protocol

from scrapers.common.article_schema import validate

log = logging.getLogger(__name__)


class _KafkaLike(Protocol):
    def produce(self, topic: str, /, *, key: bytes, value: bytes) -> None: ...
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
            self._topic,
            key=key.encode("utf-8"),
            value=json.dumps(record, ensure_ascii=False).encode("utf-8"),
        )

    def flush(self) -> None:
        remaining = self._client.flush()
        if remaining:
            log.warning("flush() timed out with %d message(s) still queued", remaining)
