import unittest

import helpers as h

DIMENSIONS = [
    ("dim_products", "product_key"),
    ("dim_customers", "customer_key"),
    ("dim_stores", "store_key"),
]


class DataCheckTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        if not h.table_exists("dwh.fact_sales"):
            raise unittest.SkipTest("A DWH nincs betöltve, előbb a funkcionális teszteket kell futtatni.")

    def test_reconciliation(self):
        self.assertEqual(
            h.row_count("hst.sales"),
            h.row_count("dwh.fact_sales") + h.row_count("dwh.rejected_sales"),
        )

    def test_sales_in_neither_table(self):
        missing = h.scalar(
            "SELECT COUNT(*) FROM hst.sales s "
            "WHERE NOT EXISTS (SELECT 1 FROM dwh.fact_sales f WHERE f.sales_id = s.sales_id) "
            "AND NOT EXISTS (SELECT 1 FROM dwh.rejected_sales r WHERE r.sales_id = s.sales_id)"
        )
        self.assertEqual(missing, 0)

    def test_sales_in_both_tables(self):
        duplicated = h.scalar(
            "SELECT COUNT(*) FROM dwh.fact_sales f "
            "JOIN dwh.rejected_sales r ON f.sales_id = r.sales_id"
        )
        self.assertEqual(duplicated, 0)

    def test_dimension_version_valid_on_sales_date(self):
        for dimension, key in DIMENSIONS:
            with self.subTest(dimension=dimension):
                invalid = h.scalar(
                    f"SELECT COUNT(*) FROM dwh.fact_sales f "
                    f"JOIN dwh.{dimension} d ON f.{key} = d.{key} "
                    f"WHERE f.{key} > 0 "
                    f"AND NOT (TO_DATE(f.date_key::TEXT, 'YYYYMMDD') >= d.valid_from "
                    f"AND TO_DATE(f.date_key::TEXT, 'YYYYMMDD') < COALESCE(d.valid_to, DATE '9999-12-31'))"
                )
                self.assertEqual(invalid, 0)

    def test_total_price_equals_unit_price_times_quantity(self):
        wrong = h.scalar(
            "SELECT COUNT(*) FROM dwh.fact_sales "
            "WHERE total_price <> ROUND(unit_price * quantity, 2)"
        )
        self.assertEqual(wrong, 0)


if __name__ == "__main__":
    unittest.main()
