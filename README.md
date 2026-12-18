# Multi-source ETL with Databricks and Delta Lake

**Which regions and product categories generated paid revenue, and which orders were left out?** This batch pipeline combines online orders, customer geography and a product catalog. It publishes daily sales and keeps enough history to investigate a bad load or restore a prior snapshot.

[Run the demo](#local-demo) · [Deploy on AWS](OPERATIONS.md) · [Query the results](sql/analytics.sql) · [Integration tests](tests/test_pipeline.py)

```mermaid
flowchart LR
  A[S3 orders] --> B[(Bronze orders)]
  C[PostgreSQL customers] --> D[(Bronze customers)]
  E[REST products] --> F[(Bronze products)]
  B --> G{Validate and join}
  D --> G
  F -->|Broadcast| G
  G -->|Invalid| Q[(Quarantine)]
  G -->|Paid| S[(Silver sales)]
  G -->|Cancelled| M[Run counts]
  S --> H[(Gold daily sales)]
  H --> M
```

## Local demo

Use Python 3.12 and a JDK such as Java 17 with java on PATH. Run all commands from the repository root. The first start downloads Delta JVM dependencies from Maven. The three inputs are local fixtures and all outputs are real Delta tables.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python src/transform.py
```

On Windows PowerShell activate with `.\.venv\Scripts\Activate.ps1`. If Maven is blocked, set `DELTA_JARS` to comma-separated absolute paths to delta-spark_2.12-3.3.2.jar and delta-storage-3.3.2.jar before launching.

The command prints a run ID, counts, table versions and total USD. Inspect `warehouse/gold_daily` with any Delta reader. Reading every Parquet file directly can double-count superseded data.

| Day | Region | Category | Paid orders | Units | USD |
| --- | --- | --- | ---: | ---: | ---: |
| 2026-01-31 | East | Outdoor | 1 | 2 | 60.00 |
| 2026-02-01 | West | Books | 2 | 4 | 47.50 |

**Seven input orders → $107.50 paid revenue.** A4 was cancelled. A5 has no customer, A6 has an unknown product and A7 has negative units. Find those last three rows in quarantine. Each gets the first applicable reason.

## Reproduce the recovery drill

```bash
PYTHONPATH=src python -m unittest discover -s tests -v
```

PowerShell users can set `$env:PYTHONPATH="src"` before running the unittest command. Tests use temporary Delta paths. They repeat a load, add a campaign field, replace the snapshot with a single $60 sale and restore the original schema and $107.50 total. Other cases cover pagination, a looping cursor, missing fields, duplicate order IDs and duplicate dimensions.

## Design decisions

- **Full snapshots.** Each order represents one sale of one SKU. A complete replacement handles corrections and deletions. Reprocessing creates new history while preserving business totals. An incremental feed would need a change sequence and delete semantics before switching to MERGE.
- **Schema evolution.** Only Bronze orders allow additive fields. Required columns are checked before writing. Silver selects known columns and validates ISO dates, positive integer quantities and nonnegative decimal USD prices with at most two fractional digits. Incompatible changes fail the run.
- **Join strategy.** Customer joins use Spark's planner. Only the small projected product lookup is explicitly broadcast. Missing references survive left joins for investigation. Duplicate dimension keys stop publication because a many-to-many join could inflate revenue.
- **Storage.** Silver and Gold partition by month to support date-range reporting without creating a directory per SKU. Filter on month for partition pruning. Gold groups by day, region and category. Run manifests record the six data table versions after publication.
- **Scope.** This is a batch reference implementation. It assumes a complete input snapshot, one writer and a manageable product catalog. It has no cross-system snapshot guarantee. Historical reports use customer regions and product categories as of the current input snapshot.

## Code map

| File | Responsibility |
| --- | --- |
| [transform.py](src/transform.py) | Pipeline orchestration, reconciliation and command line |
| [sources.py](src/sources.py) | Fixtures, S3 JSON, PostgreSQL JDBC and paginated HTTPS |
| [quality.py](src/quality.py) | Validation, joins, rejection reasons and aggregation |
| [storage.py](src/storage.py) | Delta writes, version history and recovery |
| [runtime.py](src/runtime.py) | Local Spark and Databricks sessions |
| [OPERATIONS.md](OPERATIONS.md) | Live contracts, deployment and rollback |
