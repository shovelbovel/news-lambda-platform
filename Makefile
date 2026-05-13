.PHONY: help up down logs seed test clean smoke doctor

help:
	@echo "Targets:"
	@echo "  up      - docker compose up -d, wait for healthy services"
	@echo "  down    - docker compose down"
	@echo "  logs    - tail logs from all services"
	@echo "  seed    - generate + upload synthetic articles to MinIO bronze"
	@echo "  test    - run pytest unit tests"
	@echo "  smoke   - run integration test (boots minimal subset)"
	@echo "  clean   - DESTRUCTIVE: down -v (wipes all volumes)"
	@echo "  doctor  - check Docker resources are sufficient"

up:
	docker compose up -d --wait
	@echo "All services healthy."
	@docker compose ps

down:
	docker compose down

logs:
	docker compose logs -f --tail=50

test:
	python -m pytest -q scrapers/ stream_writer/ seed_data/

smoke:
	python -m pytest -q tests/integration/

clean:
	docker compose down -v

doctor:
	@echo "Checking Docker resources..."
	@docker info | grep -E "Total Memory|CPUs"
	@echo "(Need: >= 12 GB RAM allocated to Docker, >= 4 CPUs)"

seed:
	@if [ ! -d seed_data/articles ] || [ -z "$$(ls -A seed_data/articles 2>/dev/null)" ]; then \
		echo "Generating seed articles..."; \
		python seed_data/_generate.py --count 200 --out seed_data/articles --seed 42; \
	fi
	@echo "Uploading to MinIO..."
	@MINIO_ENDPOINT=http://localhost:9000 \
	 MINIO_ROOT_USER=$$(grep ^MINIO_ROOT_USER .env | cut -d= -f2) \
	 MINIO_ROOT_PASSWORD=$$(grep ^MINIO_ROOT_PASSWORD .env | cut -d= -f2) \
	 MINIO_BUCKET_BRONZE=$$(grep ^MINIO_BUCKET_BRONZE .env | cut -d= -f2) \
	 python seed_data/_generate.py --upload-only --src seed_data/articles
	@echo "Seed complete."
