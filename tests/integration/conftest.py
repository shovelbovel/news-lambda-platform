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
