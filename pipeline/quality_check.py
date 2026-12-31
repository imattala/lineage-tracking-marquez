"""A data-quality check dbt has no native way to express: comparing a
landing table's row count against its *source CSV file* - a file dbt's
own connection to warehouse-db knows nothing about. dbt's generic tests
only ever query the warehouse; they can't reach outside it to compare
against an external file. So this is a small standalone script, manually
instrumented with the openlineage-python client (like M2's ingest.py),
emitting a custom "rowCountParity" dataset facet - not one of
OpenLineage's built-in facets - attached to the same raw_customers /
raw_orders dataset identity M2 and dbt already read/write, so it shows up
as one more fact about a dataset already in the graph rather than a
disconnected side-check.
"""

import csv
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path

import attr
import psycopg
from openlineage.client import OpenLineageClient
from openlineage.client.facet_v2 import DatasetFacet
from openlineage.client.run import Dataset, Job, Run, RunEvent, RunState

DATA_DIR = Path(__file__).parent / "data"
MARQUEZ_URL = os.environ.get("MARQUEZ_URL", "http://localhost:5000")
WAREHOUSE_DSN = os.environ.get("WAREHOUSE_DSN", "postgresql://warehouse:warehouse@localhost:5432/warehouse")
WAREHOUSE_NAMESPACE = "postgres://warehouse-db:5432"
OL_JOB_NAMESPACE = "lineage-demo"
PRODUCER = "https://github.com/imattala/lineage-tracking-marquez/pipeline/quality_check.py"

CHECKS = {
    "raw_customers": "customers.csv",
    "raw_orders": "orders.csv",
}

client = OpenLineageClient(config={"transport": {"type": "http", "url": MARQUEZ_URL}})


@attr.define
class RowCountParityDatasetFacet(DatasetFacet):
    """Custom facet: does a landing table's row count match its source CSV?"""

    csvRowCount: int = attr.field(default=0)  # noqa: N815
    tableRowCount: int = attr.field(default=0)  # noqa: N815
    matched: bool = attr.field(default=False)

    @staticmethod
    def _get_schema() -> str:
        return "https://github.com/imattala/lineage-tracking-marquez/blob/main/docs/row-count-parity-facet.json"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _csv_row_count(csv_filename: str) -> int:
    with (DATA_DIR / csv_filename).open() as f:
        return sum(1 for _ in csv.reader(f)) - 1  # minus header


def _table_row_count(table_name: str) -> int:
    with psycopg.connect(WAREHOUSE_DSN) as conn, conn.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM {table_name}")
        return cur.fetchone()[0]


def check_table(table_name: str, csv_filename: str) -> bool:
    job_name = f"check_row_count_parity_{table_name}"
    run_id = str(uuid.uuid4())
    csv_dataset = Dataset(namespace=f"file://{DATA_DIR}", name=csv_filename)
    table_dataset = Dataset(namespace=WAREHOUSE_NAMESPACE, name=f"warehouse.public.{table_name}")

    client.emit(
        RunEvent(
            eventType=RunState.START,
            eventTime=_now(),
            run=Run(runId=run_id),
            job=Job(namespace=OL_JOB_NAMESPACE, name=job_name),
            producer=PRODUCER,
            inputs=[csv_dataset],
            outputs=[table_dataset],
        )
    )

    csv_count = _csv_row_count(csv_filename)
    table_count = _table_row_count(table_name)
    matched = csv_count == table_count

    parity_facet = RowCountParityDatasetFacet(
        csvRowCount=csv_count, tableRowCount=table_count, matched=matched
    )
    checked_table_dataset = Dataset(
        namespace=WAREHOUSE_NAMESPACE,
        name=f"warehouse.public.{table_name}",
        facets={"rowCountParity": parity_facet},
    )

    client.emit(
        RunEvent(
            eventType=RunState.COMPLETE if matched else RunState.FAIL,
            eventTime=_now(),
            run=Run(runId=run_id),
            job=Job(namespace=OL_JOB_NAMESPACE, name=job_name),
            producer=PRODUCER,
            inputs=[csv_dataset],
            outputs=[checked_table_dataset],
        )
    )

    status = "OK" if matched else "MISMATCH"
    print(f"{job_name}: csv={csv_count} table={table_count} [{status}]")
    return matched


def main() -> None:
    results = [check_table(table, csv_filename) for table, csv_filename in CHECKS.items()]
    if not all(results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
