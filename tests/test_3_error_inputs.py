import unittest
from datetime import date, timedelta

import helpers as h


class ErrorInputTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        if not h.table_exists("hst.sales"):
            raise unittest.SkipTest("A HST nincs betöltve, előbb a funkcionális teszteket kell futtatni.")

    @classmethod
    def tearDownClass(cls):
        h.clear_incoming()

    def setUp(self):
        self.before = h.layer_counts()

    def assert_stopped_at(self, layer, step_type, step_name, message=""):
        run_id, state = h.run_dag(h.ETL_DAG_ID)

        self.assertEqual(state, "failed")
        self.assertEqual(h.run_status(run_id), "failed")
        steps = h.failed_steps(run_id)
        matching = [
            step for step in steps
            if step[0] == layer and step[1] == step_type and step_name in step[2] and message in step[4]
        ]
        self.assertTrue(matching, steps)
        self.assertEqual(h.layer_counts(), self.before)

    def test_missing_regions(self):
        h.deliver("batch_2")
        (h.INCOMING_DIR / "regions.csv").unlink()

        self.assert_stopped_at("staging", "check", "staging.regions", "Source file not found")

    def test_empty_stores(self):
        h.deliver("batch_2")
        (h.INCOMING_DIR / "stores.csv").write_bytes(b"")

        self.assert_stopped_at("staging", "check", "staging.stores", "Source file is empty")

    def test_header_only_promotions(self):
        h.deliver("batch_2")
        header = h.read_incoming("promotions.csv").splitlines()[0]
        h.write_incoming("promotions.csv", header + "\n")

        self.assert_stopped_at("staging", "validate", "staging.promotions", "Staging table is empty")

    def test_bad_header_regions(self):
        h.deliver("batch_2")
        lines = h.read_incoming("regions.csv").splitlines()
        lines[0] = lines[0].replace("city", "town")
        h.write_incoming("regions.csv", "\n".join(lines) + "\n")

        self.assert_stopped_at("staging", "load", "staging.regions", "Header mismatch")

    def test_different_snapshot_date_in_regions(self):
        h.deliver("batch_2")
        delivery_date = h.snapshot_date("batch_2")
        shifted = (date.fromisoformat(delivery_date) + timedelta(days=31)).isoformat()
        h.write_incoming("regions.csv", h.read_incoming("regions.csv").replace(delivery_date, shifted))

        self.assert_stopped_at("hst", "test", "assert_single_snapshot_date")

    def test_batch_1_after_batch_2(self):
        h.deliver("batch_1")

        self.assert_stopped_at("hst", "test", "assert_snapshot_date_not_decreasing")


if __name__ == "__main__":
    unittest.main()
