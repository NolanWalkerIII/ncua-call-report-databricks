import importlib.util
import unittest
from datetime import date
from pathlib import Path
from types import SimpleNamespace

SRC = Path(__file__).resolve().parents[1] / "src"
spec = importlib.util.spec_from_file_location("ncua_parameters", SRC / "_ncua_parameters.py")
parameters = importlib.util.module_from_spec(spec)
spec.loader.exec_module(parameters)


class ParametersTest(unittest.TestCase):
    def test_catalog_name(self):
        self.assertEqual(parameters.uc_name("catalog", "my_catalog2"), "my_catalog2")

    def test_invalid_destination_names(self):
        for value in ("", "some/catalog", "catalog.schema", "two words", "c`at", "a\n", "é"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                parameters.uc_name("schema", value)

    def test_quarter_bounds_and_rollover(self):
        self.assertEqual(
            parameters.quarter_periods("2025-12", "2026-06", "2026-09"),
            ["2025-12", "2026-03", "2026-06"],
        )
        self.assertEqual(parameters.quarter_end_date("2026-09"), date(2026, 9, 30))
        self.assertEqual(parameters.last_completed_quarter(date(2027, 1, 1)), "2026-12")

    def test_invalid_ranges(self):
        for start, end in (("1993-12", "2026-09"), ("2026-09", "2026-06"),
                           ("2026-09", "2026-10"), ("2026-09", "2099-12")):
            with self.subTest(start=start, end=end), self.assertRaises(ValueError):
                parameters.quarter_periods(start, end, "2026-09")

    def test_force_period_list(self):
        self.assertEqual(parameters.parse_force_periods(""), set())
        self.assertEqual(parameters.parse_force_periods(" ALL "), "all")
        self.assertEqual(parameters.parse_force_periods("2026-03, 2026-09"), {"2026-03", "2026-09"})
        with self.assertRaises(ValueError):
            parameters.parse_force_periods("2026-03,")

    def test_full_refresh_is_explicit(self):
        self.assertTrue(parameters.parse_bool("full_refresh", " TRUE "))
        self.assertFalse(parameters.parse_bool("full_refresh", "false"))
        with self.assertRaises(ValueError):
            parameters.parse_bool("full_refresh", "yes")

    def test_ingest_rejects_wrong_run_settings_before_using_spark(self):
        content = (SRC / "00_ingest_download.py").read_text(encoding="utf-8")
        cells = content.split("# COMMAND ----------")
        start = next(i for i, cell in enumerate(cells) if 'dbutils.widgets.text("catalog"' in cell)
        first_code_cells = "\n".join(cells[start:start + 2])

        def no_spark(*args, **kwargs):
            self.fail("Ingest touched Spark before rejecting bad settings")

        base = {
            "catalog": "workspace", "schema": "ncua_call_report_dev", "volume": "raw",
            "start_period": "2024-03", "end_period": "2024-06", "force_periods": "",
        }
        for extra in ({"schema": ""}, {"volume": "nested/path"}, {"end_period": "2024-04"},
                      {"force_periods": "2023-12"}, {"start_period": "2024-09"}):
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                values = {**base, **extra}
                widgets = SimpleNamespace(text=lambda *args: None, get=values.__getitem__)
                globals_ = {**vars(parameters), "dbutils": SimpleNamespace(widgets=widgets),
                            "spark": SimpleNamespace(sql=no_spark)}
                exec(compile(first_code_cells, "ingest-first-cell", "exec"), globals_)


if __name__ == "__main__":
    unittest.main()
