.PHONY: up down destroy venv seed dag urls status

up:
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
