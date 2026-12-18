"""Validate lookup cardinality before joins to prevent inflated revenue."""

from pyspark.sql import Window
from pyspark.sql import functions as F

FIELDS = [
    "order_id",
    "order_date",
    "customer_id",
    "sku",
    "units",
    "unit_price",
    "status",
]


def dimension(df, key, label):
    clean = df.select(F.trim(key).alias(key), F.trim(label).alias(label))
    stats = clean.agg(
        F.count("*"), F.countDistinct(key), F.min(key), F.min(label), F.count(label)
    ).first()
    if (
        not stats[0]
        or stats[0] != stats[1]
        or not stats[2]
        or not stats[3]
        or stats[4] != stats[0]
    ):
        raise ValueError(f"Empty, duplicate or missing values in {key} lookup")
    return clean


def classify(orders, customers, products):
    missing = set(FIELDS) - set(orders.columns)
    if missing:
        raise ValueError(f"Missing order columns {sorted(missing)}")
    raw = orders.select(*(F.trim(k).alias(k) for k in FIELDS))
    typed = (
        raw.withColumn("copies", F.count("*").over(Window.partitionBy("order_id")))
        .withColumn("day", F.expr("try_cast(order_date as date)"))
        .withColumn("qty", F.expr("try_cast(units as int)"))
        .withColumn("price", F.expr("try_cast(unit_price as decimal(14,2))"))
        .join(customers, "customer_id", "left")
        .join(F.broadcast(products), "sku", "left")
    )
    reason = (
        F.when(F.col("order_id").isNull() | (F.col("order_id") == ""), "missing_id")
        .when(F.col("copies") > 1, "duplicate_id")
        .when(
            F.col("day").isNull()
            | (F.date_format("day", "yyyy-MM-dd") != F.col("order_date")),
            "bad_date",
        )
        .when(
            F.col("qty").isNull()
            | (F.col("qty") <= 0)
            | ~F.col("units").rlike(r"^[0-9]+$"),
            "bad_units",
        )
        .when(
            F.col("price").isNull()
            | ~F.col("unit_price").rlike(r"^[0-9]+(\.[0-9]{1,2})?$"),
            "bad_price",
        )
        .when(F.col("region").isNull(), "unknown_customer")
        .when(F.col("category").isNull(), "unknown_product")
        .when(F.col("status") == "cancelled", "cancelled")
        .when(F.col("status") == "paid", "accepted")
        .otherwise("bad_status")
    )
    return typed.withColumn("outcome", reason)


def sales(rows):
    return rows.where("outcome='accepted'").select(
        "order_id",
        "day",
        "customer_id",
        "sku",
        "region",
        "category",
        "qty",
        "price",
        (F.col("qty") * F.col("price")).alias("revenue"),
        F.date_format("day", "yyyy-MM").alias("month"),
    )


def summarize(df):
    return df.groupBy("month", "day", "region", "category").agg(
        F.count("*").alias("orders"),
        F.sum("qty").alias("units"),
        F.sum("revenue").alias("revenue"),
    )
