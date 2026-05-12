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
	docker compose up -d
	@echo "Waiting for services..."
	@docker compose ps

down:
	docker compose down

logs:
	docker compose logs -f --tail=50

test:
	python -m pytest -q scrapers/ stream_writer/

smoke:
	python -m pytest -q tests/integration/

clean:
	docker compose down -v

doctor:
	@echo "Checking Docker resources..."
	@docker info | grep -E "Total Memory|CPUs"
	@echo "(Need: >= 12 GB RAM allocated to Docker, >= 4 CPUs)"

seed:
	python seed_data/_generate.py --count 200 --out seed_data/articles
	python seed_data/_generate.py --upload-only --src seed_data/articles
