# Strata: everything runs through this file.
#
#   make setup      install Python 3.12, dependencies and the Spark jars (uv)
#   make lint       ruff check + format check
#   make test       pytest on the fixtures (no Docker, GH Archive is not contacted)
#   make demo       start MinIO + Iceberg REST, run the demo sample end to end
#   make dag-test   run the Airflow DAG for one day: make dag-test DATE=2026-12-21
#   make status     reconciliation of the layers, day by day
#   make down       stop the containers of this project (data stays under data/)
#   make web-setup  install the dashboard's dependencies (pnpm, from the lockfile)
#   make web-dev    the dashboard on http://localhost:3101, built from exports/
#   make web-build  production build of the dashboard
#   make web-check  dashboard: lint, typecheck, unit tests, production build
#
# Spark runs on the host (local[4], 3 GB driver). Docker only hosts the object
# store and the catalog (576 MB of memory limits in total).

SHELL := /bin/bash
.DEFAULT_GOAL := help

ROOT := $(CURDIR)
COMPOSE := docker compose -f $(ROOT)/infra/docker-compose.yml
RUN := cd $(ROOT)/pipeline && uv run

# Airflow state stays inside the repository (data/ is gitignored). These three
# variables are all `airflow dags test` needs: see docs/DECISIONS.md.
export AIRFLOW_HOME := $(ROOT)/data/airflow
export AIRFLOW__CORE__DAGS_FOLDER := $(ROOT)/pipeline/dags
export AIRFLOW__CORE__LOAD_EXAMPLES := False

DATE ?= 2026-12-21

.PHONY: help setup lint format test up down ps demo status export dag-run dag-test \
	airflow-ui airflow-ui-password airflow-ui-down

help:
	@grep -E '^#   make' Makefile | sed 's/^#   //'

setup: ## install everything from a clean clone
	cd $(ROOT)/pipeline && uv sync --locked
	$(RUN) python -m strata.jars

lint:
	$(RUN) ruff check .
	$(RUN) ruff format --check .

format:
	$(RUN) ruff check --fix .
	$(RUN) ruff format .

test:
	$(RUN) pytest

up: ## start MinIO and the Iceberg REST catalog
	mkdir -p $(ROOT)/data/minio $(ROOT)/data/catalog
	$(COMPOSE) up -d
	$(RUN) strata init

down: ## stop the containers of this project (data is kept under data/)
	$(COMPOSE) --profile airflow-ui down

ps:
	$(COMPOSE) ps

demo: up ## the demo sample: 2025-09-10 15h and 16h, and the full day 2026-12-21
	$(RUN) strata demo

status:
	$(RUN) strata status

export:
	$(RUN) strata export

dag-run: ## the DAG for one day, no Docker: storage comes from STRATA_ENV (what daily.yml runs)
	$(RUN) airflow db migrate
	$(RUN) airflow dags test gharchive_daily $(DATE)

dag-test: up ## same, against the local stack: make dag-test DATE=2026-12-21
	@# The optional UI reads the same SQLite file: stop it while the DAG runs.
	-$(COMPOSE) --profile airflow-ui stop airflow-ui 2>/dev/null
	$(MAKE) dag-run DATE=$(DATE)

airflow-ui: ## optional: Airflow UI on http://localhost:9180 (runs recorded by `make dag-test`)
	$(RUN) airflow db migrate
	$(COMPOSE) --profile airflow-ui up -d airflow-ui
	@echo "Airflow UI: http://localhost:9180 (user admin, password: make airflow-ui-password)"

airflow-ui-password: ## print the password Airflow generated for this local container
	$(COMPOSE) --profile airflow-ui exec airflow-ui cat /opt/airflow/simple_auth_manager_passwords.json.generated

airflow-ui-down:
	$(COMPOSE) --profile airflow-ui stop airflow-ui

# The dashboard (web/): Next.js, statically rendered from the JSON exports.
# `dev` and `build` first copy exports/*.json into web/data/ when exports/ exists.
WEB := cd $(ROOT)/web && NEXT_TELEMETRY_DISABLED=1 pnpm

.PHONY: web-setup web-dev web-build web-check

web-setup: ## install the dashboard's dependencies from the lockfile
	$(WEB) install --frozen-lockfile

web-dev: ## development server on http://localhost:3101
	$(WEB) dev

web-build: ## production build (serve it with: cd web && pnpm start, port 3101)
	$(WEB) build

web-check: ## what the CI runs for the dashboard
	$(WEB) lint
	$(WEB) typecheck
	$(WEB) test
	$(WEB) build
