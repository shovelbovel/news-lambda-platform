# News Media Big Data Platform — Design

**Date:** 2026-05-12
**Owner:** Chouaib
**Status:** Approved for implementation
**Runtime target:** A second machine (not the author's). Friend will run `docker compose up` to bring it up.

---

## 1. Context & goal

A distributed Big Data platform that scrapes news articles from two sources, lands them in a Lambda-style architecture (batch + streaming), processes them through a Medallion lake (Bronze / Silver / Gold), serves analytics through a SQL warehouse, and visualizes trends in dashboards. Quality is enforced with Great Expectations; governance lives in versioned Markdown.

**The dominant non-functional requirement is portability**: the project will not be operated by the author. Every dependency must be in `docker-compose.yml`. The friend must be able to clone, `make up`, `make seed`, and see populated dashboards within ~5 minutes on a 16 GB machine.

**Out of scope** (deliberately, to keep MVP shippable):
- Kubernetes deployment (optional in the brief; Docker Compose only).
- Prometheus / Grafana monitoring stack (optional; logs + healthchecks are sufficient).
- More than 2 news sources.
- Heavy NLP (sentiment, NER, fake-news detection). Keyword frequency only.
- OpenMetadata / DataHub. Markdown catalog only.

## 2. Scope of MVP

- **Sources:** Hespress (French) + BBC News (English).
- **Ingestion:** Batch scraping triggered every 15 minutes by NiFi; each newly-found article also emitted to Kafka in near-real-time.
- **Storage:** MinIO object store, Delta Lake format for Silver + Gold.
- **Processing:** PySpark in a single-master / single-worker cluster.
- **Orchestration:** Apache NiFi for ingestion flows and Spark-job triggering.
- **Quality:** Great Expectations runs inside Spark jobs; HTML data docs served by an nginx container.
- **Warehouse:** Postgres `analytics` schema (Gold mirror).
- **BI:** Apache Superset, dashboards auto-imported on first boot.
- **Governance:** Markdown catalog + Mermaid lineage diagram in `docs/`.

## 3. Architecture

### 3.1 Services (Docker containers)

| Layer | Service | Purpose | Approx. RAM |
|---|---|---|---|
| Ingestion | `scraper-hespress` | Scrape Hespress.com (FR), expose `/scrape` HTTP endpoint, emit each article to Kafka `articles.raw`. | 250 MB |
| Ingestion | `scraper-bbc` | Same for BBC News (EN). | 250 MB |
| Orchestration | `nifi` | Schedules scraper triggers, monitors Kafka, runs `spark-submit` on a cron for the batch DAG. | 1.5 GB |
| Messaging | `kafka` + `zookeeper` | Event bus. Topic `articles.raw` (keyed by URL hash), topic `pipeline.events` (job status). | 1.5 GB |
| Stream consumer | `stream-writer` | Python consumer; writes each `articles.raw` event to Bronze as JSON immediately. | 300 MB |
| Lake | `minio` | S3-compatible storage. Buckets: `bronze`, `silver`, `gold`. | 500 MB |
| Compute | `spark-master`, `spark-worker` | Bitnami Spark 3.5, single-node cluster (1 worker, 2 GB executor). | 3 GB total |
| DQ docs | `ge-docs` (nginx) | Serves the Great Expectations HTML site at `:8085`. | 50 MB |
| Warehouse | `postgres-dwh` | Holds Gold tables in `analytics` schema for Superset; also hosts Superset's metadata DB on a separate schema. | 1 GB |
| BI | `superset` | Dashboards. | 1 GB |
| **Total** | | | **~9.5 GB** |

All services declare `mem_limit`, `healthcheck`, and `depends_on: { condition: service_healthy }`. One isolated `bridge` network. Named volumes for `minio_data`, `kafka_data`, `postgres_data`, `nifi_data`, `superset_data`, `spark_logs`.

### 3.2 Data flow (Lambda)

```
                 ┌──────────────────────────────────────┐
                 │ NiFi (every 15 min): InvokeHTTP →    │
                 │   /scrape on each scraper container  │
                 └─────────┬────────────────────────────┘
                           │
        ┌──────────────────┴────────────────────┐
        │                                       │
   scraper-hespress                        scraper-bbc
        │                                       │
        └────────────┬──────────────────────────┘
                     │  Kafka topic: articles.raw
                     ▼
              ┌──────────────┐
              │   kafka      │
              └──────┬───────┘
                     │
                     ▼
              ┌──────────────┐         SPEED PATH
              │stream-writer │ ──► MinIO bronze/streaming/...json
              └──────────────┘

         ┌─────────────────────────────────────────┐
         │ NiFi (hourly): ExecuteProcess →         │   BATCH PATH
         │   spark-submit /opt/jobs/batch_dag.py   │
         └──────────────────┬──────────────────────┘
                            │
                  ┌─────────▼──────────┐
                  │  Spark batch DAG   │
                  │  1. Bronze→Silver  │  (clean, dedupe, lang-detect, GE)
                  │  2. Silver→Gold    │  (aggregate 4 tables)
                  │  3. Gold→Postgres  │  (JDBC overwrite)
                  │  4. Write DQ HTML  │  (to minio://ge-docs/)
                  └─────────┬──────────┘
                            │
                ┌───────────┴──────────┐
                ▼                      ▼
        postgres-dwh.analytics      ge-docs nginx
                │
                ▼
            Superset dashboards
```

The streaming path is **not** a duplicate processor — it only writes raw events to Bronze quickly. The batch DAG is the single source of truth for Silver and Gold; the streaming path simply ensures Bronze stays current between batch runs.

## 4. Data model

### 4.1 Bronze — raw landing

Path: `minio://bronze/streaming/source={source}/dt={YYYY-MM-DD}/{uuid}.json`

One file per article. Schema (all stringly-typed at this layer):

```json
{
  "article_id": "uuid4",
  "source": "hespress|bbc",
  "url": "https://...",
  "scraped_at": "2026-05-12T14:33:01Z",
  "raw_html": "<html>...</html>",
  "raw_title": "...",
  "raw_author": "...",
  "raw_date_text": "12 May 2026",
  "raw_category": "...",
  "raw_content": "..."
}
```

Retention: indefinite (lake history).

### 4.2 Silver — cleaned, structured

Delta table: `minio://silver/articles/`
Partitioned by: `source`, `publish_date`
Primary key: `url` (enforced via MERGE deduplication).

| Column | Type | Notes |
|---|---|---|
| `article_id` | STRING | UUID from Bronze, kept stable |
| `source` | STRING | `hespress` / `bbc` |
| `url` | STRING | Unique. Deduplicates on MERGE. |
| `title` | STRING | HTML stripped, whitespace normalized |
| `author` | STRING | NULL if unknown |
| `publish_date` | DATE | Parsed from `raw_date_text` (locale-aware) |
| `category` | STRING | Normalized lowercase |
| `content` | STRING | HTML stripped, whitespace + Unicode normalized |
| `language` | STRING | One of `fr`, `en`, `ar`, `other` (`langdetect`) |
| `word_count` | INT | Tokenized on whitespace |
| `processed_at` | TIMESTAMP | When the Spark job wrote this row |

### 4.3 Gold — analytical tables

All Delta, all also mirrored as Postgres tables in schema `analytics`.

| Table | Grain | Key columns |
|---|---|---|
| `gold_articles_daily` | day × source | `dt DATE`, `source STRING`, `article_count BIGINT`, `avg_word_count DOUBLE`, `languages_seen ARRAY<STRING>` |
| `gold_articles_by_category` | day × source × category | `dt`, `source`, `category`, `article_count` |
| `gold_top_keywords` | day × source × keyword (top 50 per partition) | `dt`, `source`, `keyword`, `frequency BIGINT` |
| `gold_trending_topics` | rolling 24h × topic | `window_end TIMESTAMP`, `topic`, `mentions`, `delta_vs_prev_window` |
| `gold_dq_metrics` | run × layer | `run_at TIMESTAMP`, `layer`, `source`, `pct_complete`, `pct_valid`, `pct_consistent`, `rows_in`, `rows_rejected` |

**Keyword extraction** (Gold stage 2): lowercase, tokenize, strip stopwords (FR + EN lists committed in `spark_jobs/common/stopwords/`), filter tokens length ≥ 4, count per (`dt`, `source`), top 50.

**Trending topics**: a topic = a keyword whose 24h mention count is ≥ 2× its previous 24h count, with a floor of 10 mentions. Computed via window functions on `gold_top_keywords` joined to a lookback view.

## 5. Pipelines

### 5.1 Scrapers (`scrapers/{hespress,bbc}/scraper.py`)

- Flask app on port 80 inside the container, exposes `POST /scrape`.
- Scrape strategy:
  - Fetch homepage / section index page(s) using `requests` (User-Agent set; respect 1 req/sec).
  - Parse with BeautifulSoup, follow article links.
  - For each article: extract title, author, date, category, content, build `raw_html` capture.
  - Skip URLs already seen in the last 7 days (local SQLite dedupe per scraper).
  - Publish each article to Kafka `articles.raw` (JSON, key = sha256(url)).
- Return `{"scraped": N, "skipped": M, "errors": K}` to NiFi.

### 5.2 Stream writer (`stream_writer/main.py`)

- Subscribes to `articles.raw` with `aiokafka` (consumer group `bronze-writer`).
- For each message: write `{uuid}.json` to `minio://bronze/streaming/source=.../dt=.../`.
- Commit offsets after successful write (at-least-once). Idempotency from S3 key uniqueness.
- Emits a heartbeat to `pipeline.events` topic every 60 s (count of messages processed).

### 5.3 Batch DAG (`spark_jobs/batch_dag.py`)

Single `spark-submit` entry point. Runs four stages sequentially; halts on any unrecoverable failure. Each stage logs to stdout and writes a row to `gold_dq_metrics`.

**Stage 1 — Bronze → Silver**
1. Read all Bronze JSON written since `silver/_last_processed_at` watermark.
2. For each row: strip HTML (`bs4.get_text()`), normalize Unicode (NFKC), collapse whitespace, parse `raw_date_text` to DATE (try multiple formats per source), detect language with `langdetect`, compute `word_count`.
3. Drop rows where `title IS NULL` OR `content IS NULL` OR `word_count < 50` OR `publish_date IS NULL`. Write dropped rows to `silver/_rejected/dt=.../`.
4. MERGE INTO `silver/articles` ON `url` — upsert.
5. Update `silver/_last_processed_at` watermark.

**Stage 2 — DQ on Silver (Great Expectations)**
Suite `silver_articles_suite` asserts:
- `title`, `url`, `publish_date`, `content`, `language` not null
- `word_count >= 50`
- `language` ∈ `{fr, en, ar, other}`
- `publish_date <= today`
- `url` unique
If overall validity < 95% → fail the DAG and short-circuit. Otherwise continue.

**Stage 3 — Silver → Gold**
Build the 4 analytical tables. Overwrite by partition (`dt`) so reruns are idempotent.

**Stage 4 — Gold → Postgres**
JDBC overwrite of `analytics.gold_articles_daily`, `analytics.gold_articles_by_category`, `analytics.gold_top_keywords`, `analytics.gold_trending_topics`, `analytics.gold_dq_metrics`. Wrapped in a transaction per table.

### 5.4 NiFi flows

Three flows, exported as templates and auto-imported on first boot via a startup script.

1. **`scrape-trigger`** — `GenerateFlowFile` (cron `0 */15 * * * ?`) → `InvokeHTTP` to each scraper's `/scrape` → `LogAttribute` on response. Two parallel branches (one per scraper).
2. **`pipeline-events-monitor`** — `ConsumeKafka` from `pipeline.events` → `LogMessage`. Pure visibility; could be removed without affecting correctness.
3. **`batch-trigger`** — `GenerateFlowFile` (cron `0 0 * * * ?`) → `ExecuteProcess` calling `docker exec spark-master spark-submit /opt/jobs/batch_dag.py`. On failure → `PutEmail` (disabled by default; logs only).

## 6. Data quality

- GE project committed under `great_expectations/`.
- Suites: `bronze_landing_suite` (minimal — file is valid JSON, required keys present), `silver_articles_suite` (see §5.3 Stage 2), `gold_dq_metrics_suite` (sanity on the metrics table).
- Checkpoints run inside the Spark job (`great_expectations.dataset.SparkDFDataset`).
- HTML data docs regenerated after every run and written to a shared Docker volume (`ge_docs_data`) that both the Spark worker and the `ge-docs` nginx container mount. Nginx serves them at `:8085`. (Bucket copy is avoided to keep the dependency surface small — no rclone/s3fs/fuse needed.)
- Quality KPIs also surfaced in Superset (`Data Quality` dashboard fed by `gold_dq_metrics`).

## 7. Governance

`docs/data-catalog.md` documents every Silver and Gold table:
- Owner, refresh cadence, SLA, source-to-target mapping.

`docs/lineage.md` — Mermaid diagram from Kafka topic → Bronze path → Silver column → Gold table → Postgres table → Superset chart.

`docs/runbook.md` — what to do when things fail (Kafka full, MinIO disk full, Spark OOM, scraper rate-limited, GE validity < 95%).

## 8. Deployment & handoff

### 8.1 Repository layout

```
architecture/
├── docker-compose.yml
├── .env.example
├── Makefile                        # up, down, seed, logs, clean, test
├── README.md                       # the only file the friend needs to read
├── seed_data/                      # ~200 pre-scraped sample articles (committed)
├── docs/
│   ├── architecture.md
│   ├── data-catalog.md
│   ├── lineage.md
│   ├── runbook.md
│   ├── screenshots/
│   └── superpowers/specs/          # this file lives here
├── scrapers/
│   ├── hespress/ (Dockerfile, scraper.py, requirements.txt, tests/)
│   └── bbc/      (Dockerfile, scraper.py, requirements.txt, tests/)
├── stream_writer/                  (Dockerfile, main.py, requirements.txt, tests/)
├── spark_jobs/
│   ├── batch_dag.py
│   ├── bronze_to_silver.py
│   ├── silver_to_gold.py
│   ├── gold_to_postgres.py
│   └── common/                     (delta_io.py, ge_runner.py, schemas.py, stopwords/)
├── nifi/
│   ├── Dockerfile                  (base nifi + startup script)
│   └── flows/                      (exported templates *.json)
├── great_expectations/             (full GE project)
├── superset/
│   ├── Dockerfile
│   ├── superset_config.py
│   └── dashboards/                 (exported ZIPs, auto-imported on boot)
├── postgres/
│   └── init.sql                    (creates analytics schema + Superset meta schema)
└── tests/
    ├── unit/
    └── integration/                (single end-to-end smoke test)
```

### 8.2 `.env.example`

```
# MinIO
MINIO_ROOT_USER=admin
MINIO_ROOT_PASSWORD=changeme123

# Postgres
POSTGRES_USER=dwh
POSTGRES_PASSWORD=changeme123
POSTGRES_DB=analytics

# Superset
SUPERSET_SECRET_KEY=please-change-this-to-32-chars-min
SUPERSET_ADMIN_USER=admin
SUPERSET_ADMIN_PASSWORD=admin

# Kafka
KAFKA_BROKER=kafka:9092

# Scraping
SCRAPE_RATE_LIMIT_RPS=1
SCRAPE_USER_AGENT="NewsScraper/1.0 (educational project)"
```

### 8.3 Makefile targets

```
make up       # docker compose up -d, wait for healthchecks
make seed     # load seed_data/ into MinIO bronze, run batch DAG once
make logs     # tail logs from all services
make test     # run pytest unit tests
make smoke    # run integration test (boots minimal subset, asserts gold tables)
make down     # docker compose down
make clean    # docker compose down -v (wipes volumes — destructive)
```

### 8.4 Service URLs (default ports)

| Service | URL | Default creds |
|---|---|---|
| NiFi | https://localhost:8443/nifi | (single-user creds in `.env`) |
| MinIO console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| Spark master UI | http://localhost:8081 | n/a |
| Superset | http://localhost:8088 | `SUPERSET_ADMIN_USER` / `SUPERSET_ADMIN_PASSWORD` |
| GE docs | http://localhost:8085 | n/a |
| Postgres | localhost:5432 | `POSTGRES_USER` / `POSTGRES_PASSWORD` |
| Kafka (host port) | localhost:9094 | n/a |

### 8.5 Resource limits (Docker Compose `mem_limit`)

Already enumerated in §3.1. Sum: ~9.5 GB. Recommend Docker Desktop be given ≥ 12 GB.

### 8.6 Seed dataset

The author won't run the platform locally, so the seed cannot be a real scrape capture. Instead, `seed_data/` contains ~200 **synthetic** article JSON files (100 per source) — realistic enough to exercise every transformation (multiple categories, both languages, varying word counts, a few intentionally-invalid records so DQ rejection is visible). These are written by hand and/or by a small generator script (`seed_data/_generate.py`) that the author runs once locally without Docker (pure Python, no infra).

`make seed`:
1. Uploads `seed_data/*.json` to `minio://bronze/streaming/...`.
2. Triggers a one-shot `spark-submit batch_dag.py`.
3. Confirms `analytics.gold_articles_daily` is non-empty.
4. Prints next steps (open Superset, etc.).

This ensures the friend sees a working system within ~5 minutes of first boot, without waiting for live scrapes — and without requiring the author to run Docker.

Live scrapes still work once the friend starts the system: NiFi fires `/scrape` every 15 minutes and real articles start landing alongside the seed data.

## 9. Testing

- **Unit (`tests/unit/`)** — pytest for: HTML cleaning, language detection, date parsing per source, keyword extraction, GE suite definitions.
- **Integration (`tests/integration/`)** — single test that boots `kafka`, `minio`, `spark-master`, `spark-worker`, `postgres-dwh` via a reduced `docker-compose.test.yml`, pushes 5 fake articles to Kafka, waits, asserts `analytics.gold_articles_daily` has expected rows. Run via `make smoke`.
- **No tests run on the friend's machine** — they're CI / author-side only. The friend uses `make seed` to verify the system instead.

## 10. Risks & mitigations

| Risk | Mitigation |
|---|---|
| Scrapers break when target sites change HTML | Per-source unit tests with committed HTML fixtures. Scraper fails loudly, doesn't poison Silver (GE catches dropped fields). |
| Friend's Docker Desktop under-allocates RAM | README has explicit "set Docker Desktop to ≥ 12 GB" step + a `make doctor` target that checks. |
| Delta Lake jar mismatch with Spark version | Pin Bitnami Spark image + Delta jar versions in compose. Don't use `latest`. |
| Superset dashboard import fails on first boot | Dashboards are exported as ZIP and imported by a Superset init container; if import fails, README lists manual import steps. |
| Kafka offsets lost on volume wipe | Documented in runbook: `make clean` is destructive; `make down` is safe. |
| Site rate-limiting / IP block | Scrapers respect `robots.txt`, 1 req/s, exponential backoff on 429. Friend can disable a scraper via `.env` if needed. |

## 11. Non-goals (explicit, for future scope)

- Kubernetes / Helm deployment
- Prometheus + Grafana monitoring stack
- OpenMetadata / DataHub catalog
- Sentiment, NER, summarization, fake-news classifiers
- More than 2 sources
- Multi-tenant / multi-user dashboards
- Cloud deployment (S3, RDS, MSK)

If pursued later, each can be added without disrupting the medallion core.
