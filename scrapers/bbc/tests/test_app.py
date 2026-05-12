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
