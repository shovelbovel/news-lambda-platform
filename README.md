# News Media Big Data Platform

A Lambda-architecture pipeline scraping Hespress (FR) and BBC News (EN), processing
articles through a Medallion lake (Bronze/Silver/Gold) and visualizing trends.

Design: [docs/superpowers/specs/2026-05-12-news-platform-design.md](docs/superpowers/specs/2026-05-12-news-platform-design.md)

## Quick start (Phase 1 — ingestion only)

```bash
cp .env.example .env
make up        # boots minio, postgres, kafka, zookeeper, both scrapers, stream-writer
make seed      # uploads 200 synthetic articles to MinIO bronze
```

Open:
- MinIO console: http://localhost:9001  (admin / from `.env`)
- Scraper-Hespress health: http://localhost:8001/health
- Scraper-BBC health: http://localhost:8002/health

Trigger a live scrape manually (until NiFi is in place):
```bash
curl -X POST http://localhost:8001/scrape
curl -X POST http://localhost:8002/scrape
```

## Verifying the ingestion path

After `make up && make seed`:
1. Browse MinIO `bronze` bucket → expect ~200 JSON files under `streaming/source=*/dt=*/`.
2. Run `make smoke` → expect `1 passed`.

## Roadmap

- **Phase 1 (current):** Ingestion — MinIO, Postgres, Kafka, scrapers, stream-writer, seed.
- **Phase 2 (next):** Processing & Quality — Spark, Bronze→Silver→Gold, Great Expectations, Gold→Postgres.
- **Phase 3 (last):** Orchestration & Viz — NiFi flows, Superset dashboards, full docs (catalog, lineage, runbook), final smoke.

## Tear down

- `make down` — stop services, keep data.
- `make clean` — **destructive**: removes all volumes.
