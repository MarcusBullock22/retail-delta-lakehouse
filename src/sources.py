"""Read complete snapshots. The catalog is deliberately small enough to broadcast."""

import json
import os
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


def catalog(url, token):
    if not url.startswith("https://"):
        raise ValueError("Use HTTPS for the product API")
    with requests.Session() as session:
        session.headers.update({"Authorization": f"Bearer {token}"})
        retry = Retry(
            total=3, backoff_factor=0.5, status_forcelist=[429, 500, 502, 503, 504]
        )
        session.mount("https://", HTTPAdapter(max_retries=retry))
        rows, seen, params = [], set(), {}
        for _ in range(100):
            response = session.get(
                url, params=params, timeout=(5, 30), allow_redirects=False
            )
            response.raise_for_status()
            if response.status_code != 200:
                raise ValueError("Expected a complete JSON page")
            page = response.json()
            if not isinstance(page["items"], list):
                raise TypeError("Expected an items array")
            rows.extend(page["items"])
            if len(rows) > 20000:
                raise ValueError("Catalog exceeds broadcast row budget")
            cursor = page.get("next_cursor")
            if cursor is None:
                return rows
            if not isinstance(cursor, str) or not cursor or cursor in seen:
                raise ValueError("Invalid or repeated pagination cursor")
            seen.add(cursor)
            params = {"cursor": cursor}
        raise ValueError("Too many product pages")


def read_sources(spark, live):
    env = os.environ
    if live:
        path = env["ORDERS_URI"]
        if not path.startswith("s3://"):
            raise ValueError("Expected s3:// orders snapshot")
        customers = spark.read.jdbc(
            env["PG_JDBC_URL"],
            "(SELECT customer_id, region FROM public.customers) AS src",
            properties={
                "driver": "org.postgresql.Driver",
                "user": env["PG_USER"],
                "password": env["PG_PASSWORD"],
                "sslmode": "verify-full",
            },
        )
        products = catalog(env["PRODUCTS_URL"], env["PRODUCTS_TOKEN"])
    else:
        path = str(FIXTURES / "orders.json")
        customers = spark.read.json(str(FIXTURES / "customers.json"))
        products = json.loads((FIXTURES / "products.json").read_text())["items"]
    if not products or any(
        not isinstance(p, dict)
        or any(not isinstance(p.get(k), str) for k in ("sku", "category"))
        for p in products
    ):
        raise ValueError("Invalid product snapshot")
    orders = (
        spark.read.option("mode", "FAILFAST")
        .option("primitivesAsString", "true")
        .json(path)
    )
    return {
        "orders": orders,
        "customers": customers,
        "products": spark.createDataFrame(
            [(p["sku"], p["category"]) for p in products], "sku string, category string"
        ),
    }
