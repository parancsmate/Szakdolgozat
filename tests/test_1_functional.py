import unittest

import helpers as h

MASTER_TABLES = ["hst.products", "hst.customers", "hst.stores", "hst.promotions", "hst.regions"]


class FunctionalTests(unittest.TestCase):

    def test_1_reset_demo(self):
        h.deliver("batch_1")

        _, state = h.run_dag(h.RESET_DAG_ID)

        self.assertEqual(state, "success")
        for table in h.tables_in("staging"):
            self.assertEqual(h.row_count(f"staging.{table}"), 0, table)
        self.assertEqual(h.tables_in("hst"), [])
        self.assertEqual(h.tables_in("dwh"), [])
        self.assertEqual(h.scalar("SELECT COUNT(*) FROM control.etl_runs"), 0)
        self.assertEqual(h.scalar("SELECT COUNT(*) FROM control.etl_steps"), 0)
        self.assertEqual(list(h.INCOMING_DIR.glob("*.csv")), [])

    def test_2_batch_1_into_empty_database(self):
        h.deliver("batch_1")

        run_id, state = h.run_dag(h.ETL_DAG_ID)

        self.assertEqual(state, "success")
        self.assertEqual(h.run_status(run_id), "success")
        self.assertEqual(h.failed_steps(run_id), [])
        sales = len(h.unique_values("batch_1", "sales.csv", "sales_id"))
        self.assertEqual(h.row_count("hst.sales"), sales)
        self.assertEqual(h.row_count("dwh.fact_sales") + h.row_count("dwh.rejected_sales"), sales)
        for table in MASTER_TABLES:
            with self.subTest(table=table):
                self.assertGreater(h.row_count(table), 0)
                self.assertEqual(h.scalar(f"SELECT COUNT(*) FROM {table} WHERE dbt_valid_to IS NOT NULL"), 0)

    def test_3_batch_2_new_versions(self):
        h.deliver("batch_2")
        delivery_date = h.snapshot_date("batch_2")

        run_id, state = h.run_dag(h.ETL_DAG_ID)

        self.assertEqual(state, "success")
        self.assertEqual(h.run_status(run_id), "success")
        self.assertEqual(h.failed_steps(run_id), [])
        sales = len(
            h.unique_values("batch_1", "sales.csv", "sales_id") | h.unique_values("batch_2", "sales.csv", "sales_id")
        )
        self.assertEqual(h.row_count("hst.sales"), sales)
        self.assertEqual(h.row_count("dwh.fact_sales") + h.row_count("dwh.rejected_sales"), sales)
        for table, expected in h.EXPECTED_NEW_VERSIONS.items():
            with self.subTest(table=table):
                opened = h.scalar(f"SELECT COUNT(*) FROM {table} WHERE dbt_valid_from::DATE = %s::DATE", (delivery_date,))
                closed = h.scalar(f"SELECT COUNT(*) FROM {table} WHERE dbt_valid_to::DATE = %s::DATE", (delivery_date,))
                self.assertEqual(opened, expected)
                self.assertEqual(closed, expected)

    def test_4_batch_2_again_adds_nothing(self):
        before = h.layer_counts()
        h.deliver("batch_2")

        run_id, state = h.run_dag(h.ETL_DAG_ID)

        self.assertEqual(state, "success")
        self.assertEqual(h.run_status(run_id), "success")
        self.assertEqual(h.layer_counts(), before)


if __name__ == "__main__":
    unittest.main()
