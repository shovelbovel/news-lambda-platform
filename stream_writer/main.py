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
    import boto3
    from botocore.client import Config
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.environ["MINIO_ROOT_USER"],
        aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
        config=Config(signature_version="s3v4"),
    )


def _build_consumer():
    from confluent_kafka import Consumer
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
