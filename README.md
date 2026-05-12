# News Media Big Data Platform

A Lambda-architecture pipeline scraping Hespress (FR) and BBC News (EN), processing
articles through a Medallion lake (Bronze/Silver/Gold) and visualizing trends.

## Quick start

```bash
cp .env.example .env
make up
make seed
```

Then open:
- Superset (dashboards): http://localhost:8088
- MinIO console: http://localhost:9001
- NiFi: https://localhost:8443/nifi

Full docs in [docs/](docs/).

## Current status

Phase 1 (Ingestion) — in progress. Phase 2 (Processing) and Phase 3 (Viz) to follow.
