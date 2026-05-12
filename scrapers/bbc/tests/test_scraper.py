from pathlib import Path

from scrapers.bbc.scraper import parse_homepage, parse_article

FIXTURES = Path(__file__).parent / "fixtures"


def test_parse_homepage_returns_links() -> None:
    html = (FIXTURES / "homepage.html").read_text(encoding="utf-8")
    links = parse_homepage(html, base_url="https://www.bbc.com")
    assert len(links) == 2
    assert links[0]["url"] == "https://www.bbc.com/news/world/article-aaa"
    assert links[0]["category"] == "world"  # derived from URL path


def test_parse_article_extracts_required_fields() -> None:
    html = (FIXTURES / "article.html").read_text(encoding="utf-8")
    record = parse_article(
        html=html,
        url="https://www.bbc.com/news/world/article-aaa",
        category_hint="world",
    )
    assert record["source"] == "bbc"
    assert record["raw_title"] == "Top world story"
    assert record["raw_author"] == "EN Reporter 7"
    assert record["raw_date_text"] == "12 May 2026"
    assert record["raw_category"] == "world"
    assert "policy decision" in record["raw_content"]
