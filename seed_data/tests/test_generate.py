import json
from pathlib import Path

from seed_data._generate import generate_articles, ArticleRecord


def test_generate_articles_default_count(tmp_path: Path) -> None:
    out = tmp_path / "articles"
    records = generate_articles(count=10, out_dir=out, seed=42)
    files = list(out.glob("*.json"))
    assert len(records) == 10
    assert len(files) == 10


def test_generated_records_have_required_fields(tmp_path: Path) -> None:
    records = generate_articles(count=5, out_dir=tmp_path, seed=1)
    required = {
        "article_id", "source", "url", "scraped_at",
        "raw_html", "raw_title", "raw_author",
        "raw_date_text", "raw_category", "raw_content",
    }
    for rec in records:
        assert required.issubset(rec.keys())


def test_generator_is_deterministic_with_seed(tmp_path: Path) -> None:
    a = generate_articles(count=5, out_dir=tmp_path / "a", seed=99)
    b = generate_articles(count=5, out_dir=tmp_path / "b", seed=99)
    # Compare on stable fields (scraped_at differs by wall clock; URL/title shouldn't)
    assert [r["url"] for r in a] == [r["url"] for r in b]
    assert [r["raw_title"] for r in a] == [r["raw_title"] for r in b]


def test_generated_mix_of_sources(tmp_path: Path) -> None:
    records = generate_articles(count=50, out_dir=tmp_path, seed=7)
    sources = {r["source"] for r in records}
    assert sources == {"hespress", "bbc"}


def test_generates_some_invalid_records_for_dq_demo(tmp_path: Path) -> None:
    # ~5% of records should have a missing/empty field to exercise DQ later.
    records = generate_articles(count=200, out_dir=tmp_path, seed=11, invalid_fraction=0.05)
    invalid_count = sum(
        1 for r in records
        if not r["raw_title"] or not r["raw_content"] or not r["raw_date_text"]
    )
    assert 5 <= invalid_count <= 20  # between 2.5% and 10% (loose bound)
    # Invalid markers must be empty strings, not None — Bronze schema requires str.
    for r in records:
        assert isinstance(r["raw_title"], str)
        assert isinstance(r["raw_content"], str)
        assert isinstance(r["raw_date_text"], str)


def test_written_files_are_valid_json(tmp_path: Path) -> None:
    generate_articles(count=3, out_dir=tmp_path, seed=2)
    for f in tmp_path.glob("*.json"):
        data = json.loads(f.read_text(encoding="utf-8"))
        assert "article_id" in data
