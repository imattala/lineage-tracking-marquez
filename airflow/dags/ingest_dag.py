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
"""

from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator

from pipeline.load import load_table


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

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="dbt-ol run --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt",
    )

    [ingest_customers(), ingest_orders()] >> dbt_run


ingest_landing_tables()
