"""
test_flow.py - Checks the Prefect flow loads new logs and only rebuilds when it has to.

Runs the real flow, ingest and dbt against a temporary warehouse. Prefect's
test harness starts a throwaway local API once for the whole class, so nothing
is written to a real Prefect server. It checks:
 - a first run loads every log and builds checked marts
 - a second run over the same folder loads nothing and leaves dbt alone
 - a log added later is loaded and reaches the marts
 - marts left short by a failed run are rebuilt with no new logs
 - a failing data check fails the flow, and fails it again on a rerun
 - a mart that has gone missing is rebuilt

Author: Rupert

Changes made: [Rupert]
 - added the rerun after a failed check and the missing mart
"""

import csv
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

import duckdb
from prefect.testing.utilities import prefect_test_harness

PROJECT = Path(__file__).resolve().parents[1]

# let the tests import tools/ and flows/ without installing anything
sys.path.insert(0, str(PROJECT))

from flows import refresh
from tools import generate_sample_logs, ingest


class TestRefreshFlow(unittest.TestCase):

    # Rupert - Created function, starts one throwaway Prefect API for every test in the class
    @classmethod
    def setUpClass(cls):
        cls.enterClassContext(prefect_test_harness())

    # Rupert - Created function, gives each test its own raw logs, warehouse and dbt output folder
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.raw = self.root / "raw"
        self.raw.mkdir()
        self.warehouse = str(self.root / "flow.duckdb")
        # keeps dbt's target/ and logs/ out of the project folder
        env = mock.patch.dict(os.environ, {"DBT_TARGET_PATH": str(self.root / "target"),
                                           "DBT_LOG_PATH": str(self.root / "logs")})
        env.start()
        self.addCleanup(env.stop)
        self.run_results = self.root / "target" / "run_results.json"

    # Rupert - Created function, removes the generated logs, dbt output and warehouse
    def tearDown(self):
        self._tmp.cleanup()

    # Rupert - Created function, writes short flights so each dbt build stays quick
    def _flights(self, count):
        generate_sample_logs.generate(str(self.raw), flights=count, duration_s=0.5)

    # Rupert - Created function, queries the warehouse after the flow has closed it
    def _query(self, sql):
        with duckdb.connect(self.warehouse, read_only=True) as con:
            return con.execute(sql).fetchall()

    # Rupert - Created function, checks a first run loads every log and builds the marts
    def test_first_run_builds_marts(self):
        self._flights(2)
        self.assertEqual(refresh.refresh(str(self.raw), self.warehouse), (2, True))
        self.assertEqual(self._query("SELECT count(*) FROM marts.dim_flight"), [(2,)])
        self.assertEqual(self._query("SELECT count(*) FROM marts.fct_flight_metrics"), [(2,)])

    # Rupert - Created function, checks a second run over the same logs skips dbt
    def test_second_run_skips_dbt(self):
        self._flights(2)
        refresh.refresh(str(self.raw), self.warehouse)
        # dbt rewrites this file on every run or test, so it only comes back if dbt ran
        self.run_results.unlink()
        self.assertEqual(refresh.refresh(str(self.raw), self.warehouse), (0, False))
        self.assertFalse(self.run_results.exists())

    # Rupert - Created function, checks a log added after the first run reaches the marts
    def test_new_log_reaches_marts(self):
        self._flights(2)
        refresh.refresh(str(self.raw), self.warehouse)
        # the same seed rewrites the first two files byte for byte, so only the third is new
        self._flights(3)
        self.assertEqual(refresh.refresh(str(self.raw), self.warehouse), (1, True))
        self.assertEqual(self._query("SELECT source_file FROM marts.dim_flight ORDER BY source_file"),
                         [("flight_000.csv",), ("flight_001.csv",), ("flight_002.csv",)])

    # Rupert - Created function, checks marts missing a loaded flight are rebuilt with nothing new to load
    def test_marts_behind_are_rebuilt(self):
        self._flights(2)
        refresh.refresh(str(self.raw), self.warehouse)
        # loading a log outside the flow leaves the marts one flight short,
        # the same as a run that ingested it and then failed in dbt
        self._flights(3)
        ingest.ingest(str(self.raw), self.warehouse)
        self.assertEqual(refresh.refresh(str(self.raw), self.warehouse), (0, True))
        self.assertEqual(self._query("SELECT count(*) FROM marts.fct_flight_metrics"), [(3,)])

    # Rupert - Created function, checks a gyro reading past full scale fails the flow at the data checks
    # Rupert - Added a rerun, which has to run the failed checks again rather than skip them
    def test_failed_check_fails_flow(self):
        with (self.raw / "spike.csv").open("w", newline="") as handle:
            csv.writer(handle).writerows([["time_us", "gyro_roll"], ["0", "12.5"], ["500", "2500"]])
        with self.assertRaisesRegex(RuntimeError, "dbt test failed"):
            refresh.refresh(str(self.raw), self.warehouse)
        # the marts were built before the checks failed, so only the record of a passed check can tell
        with self.assertRaisesRegex(RuntimeError, "dbt test failed"):
            refresh.refresh(str(self.raw), self.warehouse)

    # Rupert - Created function, checks a mart dropped since the last run is rebuilt with no new logs
    def test_missing_mart_is_rebuilt(self):
        self._flights(2)
        refresh.refresh(str(self.raw), self.warehouse)
        with duckdb.connect(self.warehouse) as con:
            con.execute("DROP TABLE marts.fct_flight_samples")
        self.assertEqual(refresh.refresh(str(self.raw), self.warehouse), (0, True))
        self.assertEqual(self._query("SELECT count(*) FROM marts.fct_flight_samples"), [(2000,)])


if __name__ == "__main__":
    unittest.main()
