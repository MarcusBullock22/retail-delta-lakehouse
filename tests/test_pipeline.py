import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from pyspark.sql import functions as F

from quality import classify, dimension
from runtime import session
from sources import catalog, read_sources
from storage import rollback
from transform import run


def page(cursor):
    response = Mock(status_code=200)
    response.json.return_value = {"items": [{"sku": "x"}], "next_cursor": cursor}
    return response


class ApiTests(unittest.TestCase):
    @patch("requests.Session.get")
    def test_pages(self, get):
        get.side_effect = [page("second"), page(None)]
        self.assertEqual(len(catalog("https://example.org", "fake")), 2)
        self.assertEqual(get.call_args.kwargs["params"], {"cursor": "second"})

    @patch("requests.Session.get")
    def test_cursor_loop(self, get):
        get.return_value = page("again")
        with self.assertRaises(ValueError):
            catalog("https://example.org", "fake")


class PipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = session(False)
        cls.inputs = read_sources(cls.spark, False)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_invalid_lookup(self):
        customers = self.inputs["customers"]
        with self.assertRaises(ValueError):
            dimension(customers.union(customers), "customer_id", "region")

    def test_missing_column(self):
        with self.assertRaisesRegex(ValueError, "unit_price"):
            run(
                self.spark,
                "unused",
                {**self.inputs, "orders": self.inputs["orders"].drop("unit_price")},
            )

    def test_duplicates(self):
        order = self.inputs["orders"].where("order_id='A1'")
        rows = classify(
            order.union(order), self.inputs["customers"], self.inputs["products"]
        )
        self.assertEqual(rows.where("outcome='duplicate_id'").count(), 2)

    def test_snapshot_and_recovery(self):
        with TemporaryDirectory() as folder:
            root = Path(folder).as_uri()

            def read(name):
                return self.spark.read.format("delta").load(root + "/" + name)

            original = run(self.spark, root, self.inputs)
            self.assertEqual(
                original["counts"],
                {
                    "accepted": 3,
                    "cancelled": 1,
                    "unknown_customer": 1,
                    "unknown_product": 1,
                    "bad_units": 1,
                },
            )
            self.assertEqual(original["revenue_usd"], "107.50")
            self.assertEqual(read("quarantine").count(), 3)
            self.assertEqual(read("gold_daily").count(), 2)
            repeat = run(self.spark, root, self.inputs)
            self.assertEqual(repeat["revenue_usd"], "107.50")
            orders = (
                self.inputs["orders"]
                .where("order_id='A1'")
                .withColumn("campaign", F.lit("winter"))
            )
            changed = run(self.spark, root, {**self.inputs, "orders": orders})
            self.assertIn("campaign", read("bronze_orders").columns)
            self.assertEqual(changed["revenue_usd"], "60.00")
            with self.assertRaises(ValueError):
                rollback(self.spark, root, "unknown")
            rollback(self.spark, root, original["run_id"])
            self.assertEqual(
                str(read("gold_daily").agg(F.sum("revenue")).first()[0]), "107.50"
            )
            self.assertNotIn("campaign", read("bronze_orders").columns)
