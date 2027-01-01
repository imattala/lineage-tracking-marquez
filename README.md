# lineage-tracking-marquez

![OpenLineage](https://img.shields.io/badge/OpenLineage-lineage-2C5BFF)
![Marquez](https://img.shields.io/badge/Marquez-0.50.0-0D9488)
![dbt](https://img.shields.io/badge/dbt-core-FF694B?logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-2.11-017CEE?logo=apacheairflow&logoColor=white)
![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)

Tracking data lineage with [OpenLineage](https://openlineage.io/) and
[Marquez](https://marquezproject.ai/) across a small pipeline: a manually
instrumented ingestion step, an Airflow DAG, and dbt transformations — so
that both auto-instrumented and hand-emitted lineage events land in the
same connected graph, and data-quality results show up right alongside it.

Built as a portfolio project, one milestone at a time — one GitHub issue,
branch, and PR per milestone. See [merged PRs](../../pulls?q=is%3Apr+is%3Amerged)
for how it came together.

## Architecture

```
docker-compose
  ├─ marquez (API + web UI) + marquez-db    → lineage backend
  ├─ warehouse-db (Postgres)                → landing tables + dbt target
  └─ airflow (webserver + scheduler) + airflow-db → orchestration

Pipeline (the "ingest_landing_tables" Airflow DAG):

  generate synthetic CSVs (Faker, host-side)
       │  manual openlineage-python client (M2) - the event model itself
       ▼
  ingest_customers / ingest_orders  →  warehouse-db landing tables
       │  apache-airflow-providers-openlineage (M3) - auto lineage
       ├──────────────────────────────┐
       ▼                              ▼
  dbt_run (dbt-ol run)          check_row_count_parity
       │  openlineage-dbt (M4)        │  custom facet (M5) - CSV row
       ▼                              │  count vs. landing table
  staging views → marts table         │  (outside dbt's own reach)
       │
       ▼
  dbt_test (dbt-ol test)
       │  native dataQualityAssertions facets (M5)
       ▼
  one connected lineage graph in Marquez, CSV → landing → staging → mart
```

## Status

- [x] M1 — Marquez up via docker-compose
- [x] M2 — Manual OpenLineage emission for ingestion
- [x] M3 — Airflow orchestration with auto lineage
- [x] M4 — dbt transformations with lineage
- [x] M5 — Data quality facets
- [x] M6 — Polish

See the [issues](../../issues?q=is%3Aissue) and merged PRs for how each
milestone was built and verified.

## What this demonstrates

- **The OpenLineage event model itself, not just an integration's output**
  (M2) — START/COMPLETE/FAIL events, explicit run IDs, job/dataset
  naming, and dataset facets (schema, row count), all hand-emitted with
  the `openlineage-python` client before any auto-instrumentation enters
  the picture.
- **Auto-instrumentation vs. manual emission, side by side in the same
  graph** (M3) — Airflow's OpenLineage provider gives job/run lifecycle
  and parent/child hierarchy for free, but an untouched task emits *no*
  dataset lineage at all; that has to come from either the task's own
  code (M2's approach) or an integration that understands the underlying
  engine (dbt's, below).
- **Column-level lineage, which came through for free** (M4) once
  OpenLineage's own JDBC dataset-naming convention
  (`<database>.<schema>.<table>`) was followed consistently end-to-end —
  a naming mismatch between M2's hand-written emission and dbt's
  convention is exactly what silently disconnected the graph once,
  caught and fixed (see the M4 PR):

  ![Marquez lineage graph showing the unbroken chain from source CSVs through landing tables, staging models, to the mart](docs/images/lineage-graph.png)

  (Both `customers.csv`/`orders.csv` source files, both landing tables,
  both staging models, the custom quality check, and the final mart — one
  connected component, not disjoint pipelines.)
- **Data quality as part of the lineage graph, not a separate system**
  (M5) — dbt's schema tests surface as a `dataQualityAssertions` facet
  with per-assertion pass/fail, and a custom `rowCountParity` facet
  covers a check dbt structurally can't run (comparing against a CSV
  file, outside its own warehouse connection). Both were verified against
  a deliberately broken run, not just the happy path: a bad row produces
  `state: FAILED` with the specific assertion or facet showing the actual
  mismatch.

## Design decisions

- **Airflow as a vehicle, not the subject.** It's already part of the
  day-job stack this project is meant to supplement — included here only
  because orchestrator-to-transformer lineage is OpenLineage's core value
  proposition. Deliberately lightweight: `LocalExecutor`, no
  Celery/Redis/Flower.
- **Airflow 2.11.2, not the latest 3.x.** Airflow 3's official compose
  needs a separate `dag-processor` service, a `triggerer`, and JWT-secret
  auth between components — none of it relevant to a single-executor DAG
  whose only job is to demonstrate lineage, so 2.11.2 (which
  `apache-airflow-providers-openlineage` fully supports) avoids that
  incidental complexity.
- **A custom Airflow image** (`docker/airflow.Dockerfile`), baking in
  `apache-airflow-providers-openlineage`, `dbt-core`/`dbt-postgres`, and
  `openlineage-dbt` — instead of the officially-documented
  `_PIP_ADDITIONAL_REQUIREMENTS` env var, which would pay a pip-install
  tax on every container start.
- **OpenLineage's JDBC dataset-naming convention
  (`<database>.<schema>.<table>`), followed everywhere** — even in the
  hand-written M2 script, not just the integrations that apply it
  automatically. Matching convention matters more than it first looks:
  it's the only thing that makes the same physical table resolve to the
  same dataset identity whether a manual script or dbt touches it.
- **A custom OpenLineage facet for the one check dbt can't express**,
  rather than forcing every quality concern through dbt's own test
  framework — dbt's tests only ever query the warehouse, so a check that
  needs to reach outside it (the CSV's row count) has to be its own small
  script.
- **Synthetic, deliberately uninteresting e-commerce data** (Faker,
  seeded for reproducibility) — the lineage tooling is what's being
  learned here, not the dataset.

## Running it

**Prerequisites:** Docker + Docker Compose v2, Python 3.10+ (for the
host-side pipeline scripts — CSV generation and M2's manual ingestion
step run on the host, everything else runs inside the containers).

```
make up      # docker compose up -d --build - Marquez, warehouse-db, Airflow
make seed    # generate the synthetic CSVs + M2's manually instrumented ingest
make dag     # trigger the Airflow DAG (dbt run + test + the custom quality check)
make status  # container status + latest DAG run
make urls    # how to reach Marquez and Airflow
make down    # stop the stack (data persists in the named volumes)
make destroy # stop + wipe all volumes, for a genuine from-scratch run
```

Marquez's web UI (http://localhost:3000) is where the lineage graph
itself lives — search for `customer_order_summary` and open its lineage
view to see the full chain above.

## License

MIT
