.DEFAULT_GOAL := help
SHELL := /bin/bash
UV ?= uv
WORKERS ?= 2

.PHONY: help install hooks up down logs seed bench api worker test lint format typecheck check ci ci-signoff

help: ## List the available targets
	@grep -hE '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

install: ## Install dependencies (incl. dev tools) and the git hooks
	$(UV) sync --frozen
	@$(MAKE) --no-print-directory hooks

hooks: ## Use the repository's git hooks (commit format, pre-push checks)
	git config core.hooksPath .githooks

up: ## Start Postgres, Redis, the API and $(WORKERS) workers in Docker
	docker compose up -d --build --scale worker=$(WORKERS)

down: ## Stop the Docker stack (data volume is kept)
	docker compose down

logs: ## Follow API and worker logs
	docker compose logs -f api worker

seed: ## Load demo contacts (COUNT=10000 by default) and write a sample update CSV
	$(UV) run python -m scripts.seed --count $${COUNT:-10000} --reset
	$(UV) run python -m scripts.seed --csv data/contacts_update.csv --count 3000 --account acc_1

bench: ## Measure throughput with 1, 2 and 4 workers (ENTITIES=200000 by default)
	scripts/bench.sh

api: ## Run the API locally with reload (needs `docker compose up -d postgres redis`)
	$(UV) run uvicorn app.main:app --reload --port 8000

worker: ## Run one worker locally
	$(UV) run python -m app.worker

test: ## Run the test suite (needs Postgres and Redis running)
	$(UV) run pytest -q

lint: ## Lint and check formatting
	$(UV) run ruff check .
	$(UV) run ruff format --check .

format: ## Apply formatting and safe lint fixes
	$(UV) run ruff format .
	$(UV) run ruff check --fix .

typecheck: ## Static type check
	$(UV) run mypy

check: lint typecheck test ## Everything a PR must pass, against your running services

ci: ## The CI pipeline locally, on throwaway Postgres/Redis containers
	scripts/ci-local.sh

ci-signoff: ## Run CI for HEAD (if not already passed) and post a local-ci status to GitHub
	scripts/ci-local.sh --signoff
