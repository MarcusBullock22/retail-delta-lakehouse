import argparse
import json
import os
from pathlib import Path
from uuid import uuid4

from pyspark.sql import functions as F

from quality import FIELDS, classify, dimension, sales, summarize
from runtime import session
from sources import read_sources
from storage import rollback, versions, write


def run(spark, root, inputs):
    missing = set(FIELDS) - set(inputs["orders"].columns)
    if missing:
        raise ValueError(f"Missing order columns {sorted(missing)}")
    run_id = str(uuid4())
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
    spark.conf.set("spark.sql.ansi.enabled", "true")
    # Materialize once so the JDBC source cannot drift between validation and publication.
    snapshots = {}
    for name, df in inputs.items():
        dest = f"{root}/bronze_{name}"
        write(df, dest, evolve=name == "orders")
        snapshots[name] = spark.read.format("delta").load(dest)
    customers = dimension(snapshots["customers"], "customer_id", "region")
    products = dimension(snapshots["products"], "sku", "category")
    rows = classify(snapshots["orders"], customers, products).persist()
    try:
        counts = {
            r.outcome: r["count"] for r in rows.groupBy("outcome").count().collect()
        }
        if not counts.get("accepted"):
            raise ValueError(
                "No paid rows passed validation. Refusing to replace sales."
            )
        write(
            rows.where("outcome NOT IN ('accepted','cancelled')"), root + "/quarantine"
        )
        write(sales(rows), root + "/silver_sales", partition=True)
        silver = spark.read.format("delta").load(root + "/silver_sales")
        daily = summarize(silver)
        total = daily.agg(F.sum("orders"), F.sum("revenue")).first()
        if total[0] != counts["accepted"] or total[1] is None:
            raise ValueError("Sales reconciliation failed")
        write(daily, root + "/gold_daily", partition=True)
        manifest = {
            "run_id": run_id,
            "counts": counts,
            "versions": versions(spark, root),
            "revenue_usd": str(total[1]),
        }
        (
            spark.createDataFrame(
                [manifest],
                "run_id string, counts map<string,bigint>, versions map<string,bigint>, revenue_usd string",
            )
            .withColumn("completed_at", F.current_timestamp())
            .write.format("delta")
            .mode("append")
            .save(root + "/runs")
        )
        return manifest
    finally:
        rows.unpersist()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--restore", metavar="RUN_ID")
    args = parser.parse_args()
    root = (
        os.environ["DELTA_ROOT"].rstrip("/")
        if args.live
        else Path("warehouse").resolve().as_uri()
    )
    if args.live and (not root.startswith("s3://") or "/" not in root[5:]):
        parser.error("Use a dedicated S3 prefix for DELTA_ROOT")
    spark = session(args.live)
    try:
        result = (
            rollback(spark, root, args.restore)
            if args.restore
            else run(spark, root, read_sources(spark, args.live))
        )
        print(json.dumps(result, indent=2))
    finally:
        if not args.live:
            spark.stop()


if __name__ == "__main__":
    main()
