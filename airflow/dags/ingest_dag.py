"""M3: the same landing-table load as M2's manual script, but orchestrated
by Airflow with apache-airflow-providers-openlineage doing automatic
lineage emission instead of hand-written client.emit() calls - compare
the jobs this produces in Marquez (job name "ingest_landing_tables" with
child jobs "ingest_landing_tables.ingest_customers" / "...ingest_orders")
against M2's manually-named "ingest_raw_customers" / "ingest_raw_orders"
to see what auto-instrumentation gives for free (job/run lifecycle,
parent/child hierarchy) versus what had to be made explicit there
(dataset-level schema/row-count facets - this DAG's plain PythonOperator
tasks don't declare those, so they don't show up here).

M4 adds a dbt_run task downstream of both ingest tasks, via the dbt-ol
wrapper (openlineage-dbt) instead of plain `dbt run` - it builds
stg_customers/stg_orders/customer_order_summary against warehouse-db and
emits its own OpenLineage events, extending the graph from the landing
tables through staging into the mart.

M5 adds a dbt_test task downstream of dbt_run, via `dbt-ol test` - the
schema tests declared in dbt/models/**/schema.yml show up in Marquez as
a dataQualityAssertions facet on each test run's input dataset version,
with one assertion entry per test (name/column/success/actual/expected).

M5 also adds a check_row_count_parity task in parallel with dbt_run - a
check dbt has no native way to express (comparing a landing table's row
count against its source CSV file, which is outside dbt's own warehouse
connection), manually instrumented with a custom OpenLineage dataset
facet (see pipeline/quality_check.py).
"""

from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator

from pipeline.load import load_table
from pipeline.quality_check import main as run_quality_checks


@dag(
    dag_id="ingest_landing_tables",
    description="Load the synthetic customers/orders CSVs into warehouse-db, then run dbt",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["lineage-demo"],
)
def ingest_landing_tables():
    @task
    def ingest_customers() -> int:
        row_count = load_table("raw_customers")
        print(f"loaded {row_count} rows into raw_customers")
        return row_count

    @task
    def ingest_orders() -> int:
        row_count = load_table("raw_orders")
        print(f"loaded {row_count} rows into raw_orders")
        return row_count

    @task
    def check_row_count_parity() -> None:
        run_quality_checks()

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="dbt-ol run --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="dbt-ol test --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt",
    )

    ingested = [ingest_customers(), ingest_orders()]
    ingested >> dbt_run >> dbt_test
    ingested >> check_row_count_parity()


ingest_landing_tables()
