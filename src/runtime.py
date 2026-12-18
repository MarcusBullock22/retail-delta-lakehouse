import os

from pyspark.sql import SparkSession


def session(live):
    builder = SparkSession.builder.appName("Retail revenue")
    if live:
        if not os.getenv("DATABRICKS_RUNTIME_VERSION"):
            raise RuntimeError("Live mode requires Databricks classic compute")
        return builder.getOrCreate()
    from delta import configure_spark_with_delta_pip

    builder = (
        builder.master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.ui.enabled", "false")
    )
    if os.getenv("DELTA_JARS"):
        builder = builder.config("spark.jars", os.environ["DELTA_JARS"])
    else:
        builder = configure_spark_with_delta_pip(builder)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
