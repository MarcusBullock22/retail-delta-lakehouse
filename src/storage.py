from delta.tables import DeltaTable

TABLES = (
    "bronze_orders",
    "bronze_customers",
    "bronze_products",
    "quarantine",
    "silver_sales",
    "gold_daily",
)


def write(df, path, partition=False, evolve=False):
    writer = df.write.format("delta").mode("overwrite")
    if partition:
        writer = writer.partitionBy("month")
    if evolve:
        writer = writer.option("mergeSchema", "true")
    writer.save(path)


def versions(spark, root):
    return {
        name: DeltaTable.forPath(spark, f"{root}/{name}").history(1).first()["version"]
        for name in TABLES
    }


def rollback(spark, root, run_id):
    log = spark.read.format("delta").load(root + "/runs")
    records = log.filter(log.run_id == run_id).take(2)
    if len(records) != 1:
        raise ValueError("Expected one successful run ID")
    targets = records[0].versions
    current = versions(spark, root)
    # Preflight the entire version map before changing any table.
    for name in TABLES:
        _ = (
            spark.read.format("delta")
            .option("versionAsOf", targets[name])
            .load(f"{root}/{name}")
            .schema
        )
    for name in TABLES:
        if current[name] != targets[name]:
            DeltaTable.forPath(spark, f"{root}/{name}").restoreToVersion(targets[name])
    return versions(spark, root)
