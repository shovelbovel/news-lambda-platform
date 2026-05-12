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
