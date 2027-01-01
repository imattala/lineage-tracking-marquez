.PHONY: up down destroy venv seed dag urls status

up:
	# airflow/logs is gitignored, so on a fresh clone Docker would create it
	# as an empty root-owned bind-mount point - the container (UID 1000)
	# can't write to that and airflow-init fails outright. Creating it as
	# the host user first avoids that.
	mkdir -p airflow/logs
	docker compose up -d --build

down:
	docker compose down

# Full wipe, including the named volumes (Marquez/Airflow/warehouse data).
# Use this for a genuine from-scratch run.
destroy:
	docker compose down -v

venv:
	python3 -m venv .venv
	.venv/bin/pip install -q -r pipeline/requirements.txt

seed: venv
	.venv/bin/python3 pipeline/generate_data.py
	.venv/bin/python3 pipeline/ingest.py

dag:
	# DAGs start paused (AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION) - a
	# paused DAG accepts a trigger but the scheduler never runs it, so
	# unpausing is part of "trigger the pipeline", not a separate step.
	docker exec lineage-tracking-marquez-airflow-scheduler-1 airflow dags unpause ingest_landing_tables
	docker exec lineage-tracking-marquez-airflow-scheduler-1 airflow dags trigger ingest_landing_tables
	@echo "triggered - check progress with: make status"

status:
	docker compose ps
	@echo ""
	docker exec lineage-tracking-marquez-airflow-scheduler-1 airflow dags list-runs -d ingest_landing_tables 2>/dev/null | tail -5

urls:
	@echo "marquez web: http://localhost:3000"
	@echo "marquez api: http://localhost:5000/api/v1"
	@echo "airflow:     http://localhost:8080  (airflow/airflow)"
