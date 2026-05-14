# News Media Big Data Platform — Friend's Runbook

A detailed step-by-step guide to run the news scraping + data lake pipeline on your machine.

---

## Prerequisites

Before starting, verify your machine meets these requirements:

### Hardware
- **RAM:** 16 GB minimum (Docker will use ~8-10 GB for all services)
- **Disk space:** 10 GB free (MinIO volumes, Docker images, Postgres data)
- **CPU:** 4 cores recommended

### Software
- **Docker Desktop** (latest version for your OS — Windows, Mac, or Linux)
  - Windows: [Docker Desktop for Windows](https://docs.docker.com/desktop/install/windows-install/)
  - Mac: [Docker Desktop for Mac](https://docs.docker.com/desktop/install/mac-install/)
  - Linux: [Docker Engine](https://docs.docker.com/engine/install/) + Docker Compose
- **Git** (to clone the repo)
- **Python 3.11+** (for running `make` commands and seed generation)
  - Windows: [python.org](https://www.python.org/downloads/)
  - Mac/Linux: Usually pre-installed; run `python3 --version` to check

### Quick check
```bash
# Test Docker is working
docker --version
docker compose --version

# Test Python is available
python --version  # or python3 --version on Mac/Linux

# Check available RAM (Docker's allocated memory)
# On Windows/Mac: Docker Desktop > Settings > Resources > Memory
# Verify it shows >= 10 GB
```

If any of these are missing or Docker shows < 10 GB RAM, install/upgrade before continuing.

---

## Step 1: Extract the project folder

If you received the folder directly (not from GitHub), simply extract it to a location on your machine:

```bash
# Windows
# Just unzip the folder or copy it to your preferred location

# Mac/Linux
unzip architecture.zip
cd architecture
```

**Already have the folder?** Skip this step and go to Step 2.

---

## Step 2: Create the `.env` configuration file

The project uses environment variables for database credentials, S3 bucket names, Kafka topics, etc. A template is provided.

```bash
cp .env.example .env
```

This creates a `.env` file in the project root. The defaults are safe for local development:
- MinIO user: `minioadmin` / password: `minioadmin123`
- Postgres user: `dwh_user` / password: `dwh_pass`
- Kafka topic: `articles-raw`
- MinIO buckets: `bronze`, `silver`, `gold`

**Optional:** If you want to customize (e.g., change credentials), edit `.env` and change the values. Most people can skip this and use defaults.

---

## Step 3: Start all services

This command boots MinIO, PostgreSQL, Kafka, Zookeeper, and both web scrapers.

```bash
make up
```

**What this does:**
1. Builds Docker images for scrapers and stream-writer (one-time, ~2 min on first run)
2. Starts 9 containers: zookeeper, kafka, kafka-bootstrap, minio, minio-bootstrap, postgres-dwh, scraper-hespress, scraper-bbc, stream-writer
3. Waits for all services to report healthy
4. Returns when ready (usually 30–60 seconds)

**Expected output:**
```
All services healthy.
CONTAINER ID   IMAGE                              STATUS              ...
abc123...      minio/minio:...                    Up 2 minutes (healthy)
def456...      bitnami/kafka:...                  Up 2 minutes (healthy)
... (7 more)
```

If services don't become healthy, see **Troubleshooting** below.

---

## Step 4: Load seed data (synthetic articles)

The project includes 200 pre-generated articles in JSON format. This step uploads them to MinIO's Bronze bucket (the data lake's raw-data layer).

```bash
make seed
```

**What this does:**
1. Checks if articles are already generated; if not, generates 200 articles with random content
2. Connects to MinIO using credentials from `.env`
3. Uploads articles as JSON objects to the `bronze` bucket, organized by source and date
4. Reports completion

**Expected output:**
```
Uploading to MinIO...
Seed complete.
```

This typically takes 10–30 seconds. If it times out, see **Troubleshooting**.

---

## Step 5: Verify the setup

### 5a. Check MinIO (visual inspection)

Open [http://localhost:9001](http://localhost:9001) in your browser.

- **Username:** `minioadmin`
- **Password:** `minioadmin123`

You should see:
- Left sidebar: three buckets (bronze, silver, gold)
- Click **bronze** → you should see folders like `streaming/source=hespress/dt=2026-05-14/` containing JSON files
- Count the files; you should have roughly 200 files spread across sources and dates

### 5b. Check scraper health endpoints

Both scrapers expose health checks:

```bash
curl http://localhost:8001/health   # Hespress scraper
curl http://localhost:8002/health   # BBC News scraper
```

Both should return `200 OK`. If not, check logs (see below).

### 5c. Run the smoke test (integration test)

This test verifies the entire ingestion pipeline: Kafka → stream-writer → MinIO.

```bash
make smoke
```

**Expected output:**
```
tests/integration/test_phase1_ingestion.py::test_kafka_to_minio_e2e PASSED  [100%]
======================== 1 passed in 2.34s ========================
```

If the test fails, see **Troubleshooting**.

---

## Step 6 (Optional): Trigger live scrapes

The scrapers can pull fresh articles from Hespress (French news) and BBC News (English news) in real time.

```bash
# Scrape Hespress
curl -X POST http://localhost:8001/scrape

# Scrape BBC News
curl -X POST http://localhost:8002/scrape
```

These are **slow** (30–60 seconds each) because they respect rate limits and parse real websites. Progress is logged; you can watch it with:

```bash
make logs
```

After scraping completes, refresh MinIO console (Step 5a) and you'll see new articles in the bronze bucket under today's date.

---

## Step 7: Run the test suite

Verify the codebase is working as expected:

```bash
make test
```

**Expected output:**
```
tests/test_*.py ...
======================== 22 passed in 1.23s ========================
```

All 22 tests should pass. If any fail, see **Troubleshooting**.

---

## Stopping services

When you're done:

```bash
# Stop all containers (keep data)
make down

# OR, destructively wipe all data (reset for fresh start)
make clean
```

After `make clean`, you'll need to run `make up && make seed` again to restart with fresh data.

---

## Troubleshooting

### Problem: `docker compose up` fails immediately

**Cause:** Docker Desktop is not running.

**Fix:**
1. Launch Docker Desktop from your applications menu
2. Wait 30 seconds for it to fully start
3. Run `make up` again

### Problem: Services show "unhealthy" after `make up`

**Cause:** Insufficient RAM or slow disk. Services need time to start.

**Fix:**
1. Run `make doctor` to check Docker resources:
   ```bash
   make doctor
   ```
   Verify it shows >= 12 GB RAM allocated to Docker. If not, go to Docker Desktop > Settings > Resources > Memory and increase it.
2. Wait another 30 seconds and check health:
   ```bash
   docker compose ps
   ```
3. If still unhealthy, check logs:
   ```bash
   make logs
   ```
   Look for error messages in minio, kafka, or postgres containers.

### Problem: `make seed` times out

**Cause:** MinIO is not healthy or network is slow.

**Fix:**
1. Verify MinIO is healthy:
   ```bash
   docker compose ps | grep minio
   ```
   Both `minio` and `minio-bootstrap` should show `(healthy)`.
2. If `minio-bootstrap` is still running, wait and try again.
3. If timeout persists, check network:
   ```bash
   docker compose logs minio
   ```
   Look for errors about buckets or connection.

### Problem: MinIO shows no articles after `make seed`

**Cause:** Seed upload failed silently or articles weren't generated.

**Fix:**
1. Check if articles were generated:
   ```bash
   ls seed_data/articles/
   ```
   Should show files like `article_0.json`, `article_1.json`, etc.
2. If empty, regenerate:
   ```bash
   rm -rf seed_data/articles/
   make seed
   ```
3. Verify connection to MinIO:
   ```bash
   docker compose logs stream-writer | tail -20
   ```
   Look for connection errors.

### Problem: Health endpoints return errors

**Cause:** Scrapers are crashing or Kafka is not ready.

**Fix:**
1. Check scraper logs:
   ```bash
   docker compose logs scraper-hespress
   docker compose logs scraper-bbc
   ```
2. Verify Kafka is healthy:
   ```bash
   docker compose ps | grep kafka
   ```
3. Restart scrapers:
   ```bash
   docker compose restart scraper-hespress scraper-bbc
   ```

### Problem: `make test` fails

**Cause:** Dependencies not installed or missing test data.

**Fix:**
1. Install Python dependencies:
   ```bash
   pip install -r scrapers/common/requirements.txt
   pip install -r stream_writer/requirements.txt
   ```
2. Verify seed data exists:
   ```bash
   ls seed_data/articles/ | wc -l
   ```
   Should show ~200 files.
3. Run tests again:
   ```bash
   make test
   ```

### Problem: Disk space running low

**Cause:** Docker volumes and images accumulate over time.

**Fix:**
```bash
# Remove stopped containers and unused images
docker system prune -a

# OR, full reset
make clean
docker system prune -a
```

### I'm stuck — where do I get help?

1. **Check the logs:**
   ```bash
   make logs     # tail all services
   docker compose logs SERVICE_NAME     # one service, e.g. kafka
   ```

2. **Check Docker is working:**
   ```bash
   docker ps
   docker compose ps
   ```

3. **Restart everything:**
   ```bash
   make down
   docker system prune -a
   make up
   make seed
   ```

4. **Check the design doc** for architectural context:
   - [docs/superpowers/specs/2026-05-12-news-platform-design.md](docs/superpowers/specs/2026-05-12-news-platform-design.md)

---

## What's running (Phase 1 — Ingestion)

This is what "make up" starts:

| Service | Purpose | Port | Health Check |
|---------|---------|------|--------------|
| **zookeeper** | Kafka's coordination service | 2181 | TCP check |
| **kafka** | Event streaming broker | 9094 | Topic list |
| **kafka-bootstrap** | Auto-creates Kafka topics | — | One-shot |
| **minio** | S3-compatible data lake | 9000, 9001 | HTTP `/minio/health/live` |
| **minio-bootstrap** | Auto-creates MinIO buckets | — | One-shot |
| **postgres-dwh** | Data warehouse (Phase 2) | 5432 | `pg_isready` |
| **scraper-hespress** | Hespress (French) web scraper | 8001 | `/health` endpoint |
| **scraper-bbc** | BBC News (English) scraper | 8002 | `/health` endpoint |
| **stream-writer** | Kafka→MinIO pipeline | — | Process check |

**Data flow (Phase 1):**
```
Scraper (HTTP) → Kafka (topic: articles-raw) → Stream-writer (Python) → MinIO (bronze bucket)
                                                    ↓
                                              Validation, JSON encoding, dedup
```

When you run `make seed`, articles bypass the scrapers and go directly to MinIO. You can also trigger live scrapes with `curl -X POST http://localhost:8001/scrape`.

---

## What's next? (Phase 2 & 3)

This current setup (Phase 1) focuses on **ingestion**: scraping articles and landing them in MinIO Bronze.

**Phase 2** will add:
- **PySpark** for data transformation (Bronze → Silver → Gold)
- **Great Expectations** for data quality validation
- **Delta Lake** for versioned, structured data
- Load Gold tables into PostgreSQL data warehouse

**Phase 3** will add:
- **Apache NiFi** for orchestration (scheduled scrapes, retry logic)
- **Apache Superset** for dashboards and visualization
- Documentation (lineage, catalog, runbook)

For now, enjoy exploring the Bronze bucket in MinIO and experimenting with live scrapes!

---

## Quick reference (copy-paste commands)

```bash
# Initial setup
cp .env.example .env
make up

# Load data
make seed

# Verify
make smoke

# Inspect
make logs

# Clean up
make down

# Full reset
make clean
docker system prune -a
```

**Useful direct commands:**
```bash
# Browse MinIO
open http://localhost:9001   # Mac
start http://localhost:9001  # Windows

# Scrape live
curl -X POST http://localhost:8001/scrape
curl -X POST http://localhost:8002/scrape

# Tail logs
docker compose logs -f

# List containers
docker compose ps
```

---

## Questions or issues?

1. **Stuck on setup?** Re-read the Prerequisites section and run `make doctor`.
2. **Service not starting?** Check `make logs` and search the Troubleshooting section.
3. **Want to explore the code?** Check the [design doc](docs/superpowers/specs/2026-05-12-news-platform-design.md).

Enjoy! 🚀
