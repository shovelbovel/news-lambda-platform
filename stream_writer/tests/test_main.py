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
