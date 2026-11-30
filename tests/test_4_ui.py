import os
import unittest

from streamlit.testing.v1 import AppTest

import helpers as h

os.environ["DATABASE_URL"] = h.READER_DATABASE_URL
os.environ["AIRFLOW_URL"] = h.AIRFLOW_URL
os.environ["AIRFLOW_USERNAME"] = h.AIRFLOW_USERNAME
os.environ["AIRFLOW_PASSWORD"] = h.AIRFLOW_PASSWORD
os.environ["DATA_DIR"] = str(h.DATA_DIR)

APP_SOURCE = (h.WEB_DIR / "app.py").read_text(encoding="utf-8")
APP_HEAD = f"import sys\nsys.path.insert(0, {str(h.WEB_DIR)!r})\n" + APP_SOURCE.split("st.set_page_config")[0]
LAYER_SCHEMAS = ["staging", "hst", "mapping", "dwh"]


def open_page(page: str) -> AppTest:
    app = AppTest.from_string(f"{APP_HEAD}\n{page}()\n", default_timeout=60)
    app.run()
    return app


def button(app: AppTest, label: str):
    return next(item for item in app.button if item.label == label)


class UiTests(unittest.TestCase):

    def assert_no_errors(self, app: AppTest):
        self.assertEqual([item.value for item in app.exception], [])
        self.assertEqual([item.value for item in app.error], [])

    def test_1_load_page(self):
        self.assertFalse(h.is_busy())
        h.deliver("batch_2")

        app = open_page("load_page")

        self.assert_no_errors(app)
        self.assertEqual([item.value for item in app.title], ["Betöltés"])
        self.assertEqual(
            [item.value for item in app.subheader],
            ["Szállítmányok", "Landing zone", "Utolsó betöltés"],
        )
        deliver_buttons = [item for item in app.button if item.label == "Szállítás"]
        self.assertEqual(len(deliver_buttons), len(h.batch_folders()))
        self.assertTrue(all(not item.disabled for item in deliver_buttons))
        self.assertFalse(button(app, "Betöltés indítása").disabled)

    def test_2_runs_page(self):
        app = open_page("runs_page")

        self.assert_no_errors(app)
        self.assertGreaterEqual(len(app.dataframe), 1)
        self.assertGreater(len(app.selectbox[0].options), 0)
        self.assertGreater(len(app.selectbox[1].options), 0)
        self.assertTrue(app.code)
        self.assertTrue(app.code[0].value.strip())

    def test_3_layers_page(self):
        app = open_page("layers_page")

        for schema in LAYER_SCHEMAS:
            with self.subTest(schema=schema):
                app.radio[0].set_value(schema).run()
                self.assert_no_errors(app)
                self.assertGreater(len(app.selectbox[0].options), 0)
                self.assertTrue(app.caption[0].value.startswith(f"{schema}."))

    def test_4_quality_page(self):
        app = open_page("quality_page")

        self.assert_no_errors(app)
        self.assertEqual(
            [item.value for item in app.subheader],
            [
                "Eladások egyeztetése",
                "Elutasítások oka",
                "Ismeretlen dimenziókulcsok a fact_sales-ben",
                "Ismeretlen attribútumértékek",
                "Az utolsó futás tesztjei",
            ],
        )
        self.assertEqual(len(app.success), 1)

    def test_5_reset_page(self):
        app = open_page("reset_page")

        self.assert_no_errors(app)
        self.assertTrue(button(app, "Visszaállítás indítása").disabled)
        self.assertEqual([item.value for item in app.subheader], ["Korábbi visszaállítások"])
        app.checkbox[0].check().run()
        self.assertFalse(button(app, "Visszaállítás indítása").disabled)

    def test_6_buttons_disabled_while_loading(self):
        h.deliver("batch_2")
        run_id = h.trigger(h.ETL_DAG_ID)
        try:
            load = open_page("load_page")
            reset = open_page("reset_page")
            reset.checkbox[0].check().run()

            self.assertTrue(load.info)
            self.assertTrue(all(item.disabled for item in load.button))
            self.assertTrue(reset.info)
            self.assertTrue(button(reset, "Visszaállítás indítása").disabled)
        finally:
            self.assertEqual(h.wait_for(h.ETL_DAG_ID, run_id), "success")


if __name__ == "__main__":
    unittest.main()
