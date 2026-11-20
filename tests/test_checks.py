"""
test_checks.py - Checks the dbt data checks pass on good logs and catch bad ones.

Runs the real ingest, dbt run and dbt test against a temporary warehouse.
Each bad log here breaks exactly one check, and the test confirms that check
is the one that fails:
 - generated sample flights pass every check
 - a reading past the gyro's full scale
 - a sample with no timestamp
 - two samples at the same time in one flight

Author: Rupert
"""

import csv
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

PROJECT = Path(__file__).resolve().parents[1]

# let the tests import tools/ without installing anything
sys.path.insert(0, str(PROJECT))

from tools import generate_sample_logs, ingest

DBT = Path(sys.executable).with_name("dbt")


class TestDataChecks(unittest.TestCase):

    # Rupert - Created function, gives each test its own raw logs and warehouse
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.raw = self.root / "raw"
        self.raw.mkdir()
        self.warehouse = self.root / "checks.duckdb"

    # Rupert - Created function, removes the generated logs, dbt output and warehouse
    def tearDown(self):
        self._tmp.cleanup()

    # Rupert - Created function, writes the supplied header and rows without changing their text
    def _write(self, name, fields, rows):
        with (self.raw / name).open("w", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(fields)
            writer.writerows(rows)

    # Rupert - Created function, loads the logs, builds the models and returns the dbt test run
    def _check(self):
        ingest.ingest(str(self.raw), str(self.warehouse))
        env = os.environ.copy()
        env["FLIGHTLOG_WAREHOUSE_PATH"] = str(self.warehouse)
        # plain output, so the failure lines can be matched as text
        paths = ["--no-use-colors", "--profiles-dir", str(PROJECT), "--project-dir", str(PROJECT),
                 "--target-path", str(self.root / "target"), "--log-path", str(self.root / "logs")]
        built = subprocess.run([str(DBT), "run"] + paths, env=env, capture_output=True, text=True)
        self.assertEqual(built.returncode, 0, built.stdout + built.stderr)
        return subprocess.run([str(DBT), "test"] + paths, env=env, capture_output=True, text=True)

    # Rupert - Created function, checks the run failed on exactly the named data check
    def _assert_only_failure(self, result, test_name):
        output = result.stdout + result.stderr
        self.assertNotEqual(result.returncode, 0, output)
        self.assertIn("FAIL 1 " + test_name, output)
        self.assertIn("ERROR=1", output)

    # Rupert - Created function, checks generated flights pass every check
    def test_sample_flights_pass(self):
        generate_sample_logs.generate(str(self.raw), flights=2, duration_s=0.5)
        result = self._check()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("ERROR=0", result.stdout)

    # Rupert - Created function, checks a gyro reading past full scale fails the range check
    def test_gyro_past_full_scale_fails(self):
        self._write("spike.csv", ["time_us", "gyro_roll"], [["0", "12.5"], ["500", "2500"]])
        self._assert_only_failure(self._check(), "within_range_stg_flight_samples_gyro_roll")

    # Rupert - Created function, checks a sample with a blank time fails the timestamp check
    def test_missing_timestamp_fails(self):
        self._write("gap.csv", ["time_us", "gyro_roll"], [["0", "1.0"], ["", "2.0"], ["1000", "3.0"]])
        self._assert_only_failure(self._check(), "not_null_stg_flight_samples_time_us")

    # Rupert - Created function, checks a repeated timestamp in one flight fails the sample key check
    def test_repeated_timestamp_fails(self):
        self._write("repeat.csv", ["time_us", "gyro_roll"], [["0", "1.0"], ["500", "2.0"], ["500", "2.5"]])
        self._assert_only_failure(self._check(), "unique_together_fct_flight_samples")


if __name__ == "__main__":
    unittest.main()
