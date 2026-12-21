# Running the AWS job

Use an isolated development prefix for the first run. Every run replaces the six data tables under the selected root. Only the run log is append-only.

## Provision the inputs

1. Upload [orders.json](../fixtures/orders.json) to an immutable S3 snapshot prefix. Supply newline-delimited JSON with the seven fields shown. Use unique string order IDs, ISO dates, integer units, USD unit prices and lowercase paid or cancelled status. Supply the full history each time. Wait for the producer's completion signal before starting. A partial nonempty snapshot can replace good data.
2. In a disposable PostgreSQL database, use [customers.sql](../sql/customers.sql) to create the example lookup. Grant the job account SELECT on public.customers. Both customer_id and region are text. Configure trusted server CA certificates for JDBC verify-full on the cluster.
3. Serve [products.json](../fixtures/products.json) over HTTPS or point to a matching endpoint. GET accepts a bearer token and optional cursor query parameter. Each page returns an items array of string sku and category pairs and a next_cursor string or null. The driver allows up to 100 pages and 20,000 products. Keep responses small. For larger catalogs, land pages in object storage and remove the forced broadcast.

## Configure compute

Use a dedicated AWS Databricks classic cluster with a Spark 3.5 Delta runtime, requests installed, and network access to PostgreSQL, the product host and Maven. The job attaches PostgreSQL JDBC. Keep local PySpark and delta-spark packages off this cluster. Grant read access to the input prefix and read/write access to a separate Delta prefix through the cluster identity or approved external locations. Restrict access to raw and quarantine data.

Set these cluster environment variables. Substitute secret references for credentials and restrict cluster access to trusted operators.

```text
ORDERS_URI=s3://example-input/snapshots/2026-02-01/orders.json
DELTA_ROOT=s3://example-output/dev/retail
PG_JDBC_URL=jdbc:postgresql://db.example.org:5432/retail
PG_USER={{secrets/retail/pg-user}}
PG_PASSWORD={{secrets/retail/pg-password}}
PRODUCTS_URL=https://api.example.org/products
PRODUCTS_TOKEN={{secrets/retail/products-token}}
```

With an authenticated Databricks CLI and the development workspace selected, run from the repository root containing `databricks.yml`.

```bash
export BUNDLE_VAR_cluster_id="your-cluster-id"
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev retail
```

The bundle runs on demand. The task executes src/transform.py with --live. Review job output and [analytics.sql](../sql/analytics.sql) after replacing its example paths. Compare input counts with the producer's control totals before releasing reports. Inspect reject counts and revenue changes from the preceding successful run. Set a schedule only after agreeing on source readiness and acceptable rejection thresholds.

## Recovery

Each table commits independently. A failed job can leave partially refreshed tables. Readers needing consistency should pin all reads to one successful manifest using Delta versionAsOf. Stop competing writes before recovery.

1. Choose a known good run_id from runs. Check that history and referenced files still exist. The built-in preflight checks version metadata only. VACUUM or object deletion can make recovery impossible.
2. Locally run the command below from the same working directory. On Databricks use a one-off copy of the Python task with parameters `["--live","--restore","RUN_ID"]` and the same output root. Replace RUN_ID with the chosen UUID.
3. Check the printed versions, Gold totals and quarantine counts. Restore writes new Delta commits and leaves runs unchanged. Keep the chosen manifest ID for pinned readers. If interrupted, repair the underlying issue and rerun the same restore before resuming writes.

```bash
python src/transform.py --restore RUN_ID
```

If the first publication failed before a manifest was created, correct the inputs and rerun the full job. Maintain backups and choose retention to cover the required recovery window. Delta history alone cannot recover deleted storage.
