# Every recipe is a plain command, so it works from PowerShell and Git Bash alike.
SERVICES := source-db warehouse-db graphdb openmetadata notifications team-db superset

export DAGSTER_HOME := $(CURDIR)/.dagster_home
export PYTHONUTF8 := 1

.PHONY: up down seed parse demo team ui query notifications export-dashboards test lint format types pytest clean

.env: | .env.example
	uv run --no-project python -c "import shutil; shutil.copy('.env.example', '.env')"

.dagster_home/dagster.yaml: dagster.yaml
	uv run --no-project python -c "import os, shutil; os.makedirs('.dagster_home', exist_ok=True); shutil.copy('dagster.yaml', '.dagster_home')"

# Waiting on named services avoids --wait failing on the one-shot om-migrate job.
up: .env
	uv sync
	docker compose up -d --build --wait --wait-timeout 600 $(SERVICES)
	uv run python -m kg_demo.superset

down: .env
	docker compose down

seed: .env
	uv run python -m kg_demo.seed

# Dagster reads the dbt manifest when it loads the code.
parse: .env
	uv run --env-file .env dbt parse --quiet --project-dir dbt --profiles-dir dbt

demo: seed parse .dagster_home/dagster.yaml
	uv run python -m kg_demo.run kg_demo_job

# The other team copies the knowledge graph to its own database, for its dashboard.
team: parse .dagster_home/dagster.yaml
	uv run python -m kg_demo.run team_job

ui: parse .dagster_home/dagster.yaml
	uv run dagster dev -m kg_demo.definitions

# Example: make query Q=storeys_below_threshold
query: .env
	uv run python -m kg_demo.query $(Q)

# The messages that the pipeline sent about rejected rows.
notifications: .env
	docker compose logs --no-log-prefix notifications

# Saves changes made in Superset to superset/assets. Without this, the next make up replaces them.
export-dashboards: .env
	uv run python -m kg_demo.superset export

# The tests load the Dagster code, which needs the dbt manifest. The checks then run side by side.
test: parse
	$(MAKE) --no-print-directory -j4 --output-sync=target lint format types pytest

lint:
	uv run ruff check .

format:
	uv run ruff format --check .

types:
	uv run mypy

pytest:
	uv run pytest -q

# Deletes this project's containers, volumes and generated files. Keeps .env and .venv.
clean: .env
	docker compose down --volumes
	uv run --no-project python -c "import shutil; [shutil.rmtree(d, ignore_errors=True) for d in ('output', '.dagster_home', 'dbt/target', 'dbt/logs')]"
