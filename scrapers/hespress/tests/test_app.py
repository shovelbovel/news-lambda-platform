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
