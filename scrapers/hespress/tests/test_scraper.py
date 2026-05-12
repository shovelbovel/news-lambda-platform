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
