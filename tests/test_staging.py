"""
test_staging.py - Checks the dbt staging table against small decoded log files.

Runs the real ingest and dbt steps against a temporary warehouse, so the
checks cover the raw text boundary as well as the SQL projection:
 - mixed header names and numeric types
 - absent and blank optional fields
 - failed conversions leaving the previous staging table intact
 - a rebuild after the raw table gains a new alias

Author: Rupert
"""

import csv
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import duckdb

PROJECT = Path(__file__).resolve().parents[1]

# let the tests import tools/ without installing anything
sys.path.insert(0, str(PROJECT))

from tools import ingest

DBT = Path(sys.executable).with_name("dbt")


class TestStaging(unittest.TestCase):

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

    # Rupert - Created function, loads the test logs and builds staging through the real dbt command
    def _stage(self, succeeds=True):
        ingest.ingest(str(self.raw), str(self.warehouse))
        env = os.environ.copy()
        env["FLIGHTLOG_WAREHOUSE_PATH"] = str(self.warehouse)
        result = subprocess.run(
            [str(DBT), "run", "--profiles-dir", str(PROJECT),
             "--project-dir", str(PROJECT), "--target-path", str(self.root / "target"),
             "--log-path", str(self.root / "logs")],
            env=env, capture_output=True, text=True)
        if succeeds:
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        else:
            self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("Conversion Error", result.stdout + result.stderr)

    # Rupert - Created function, queries the finished warehouse after dbt closes its connection
    def _query(self, sql):
        with duckdb.connect(str(self.warehouse), read_only=True) as con:
            return con.execute(sql).fetchall()

    # Rupert - Created function, checks per-row fallback across named, numbered and spaced headers
    def test_mixed_headers_keep_values_and_types(self):
        self._write("named.csv", ["time_us", "gyro_roll", "setpoint_roll", "motor_0"],
                    [["0", "1.25", "2.5", "1000"]])
        self._write("numbered.csv", ["time (us)", "gyroADC[0]", "setpoint[0]", "motor[0]"],
                    [["500", "-3.5", "4.75", "2047"]])
        self._write("spaced.csv", ["TIME", "gyro [0]", "setpoint [0]", "motor 0"],
                    [["1000", "5.5", "-6.25", "48"]])
        self._stage()
        rows = self._query("SELECT source_file, time_us, gyro_roll, setpoint_roll, motor_0 "
                           "FROM staging.stg_flight_samples ORDER BY source_file")
        self.assertEqual(rows, [("named.csv", 0, 1.25, 2.5, 1000.0),
                                ("numbered.csv", 500, -3.5, 4.75, 2047.0),
                                ("spaced.csv", 1000, 5.5, -6.25, 48.0)])
        columns = dict(self._query("SELECT column_name, data_type FROM information_schema.columns "
                                   "WHERE table_schema = 'staging' AND table_name = 'stg_flight_samples'"))
        self.assertEqual(columns.pop("source_file"), "VARCHAR")
        self.assertEqual(columns.pop("time_us"), "BIGINT")
        self.assertEqual(set(columns.values()), {"DOUBLE"})
        self.assertEqual(len(columns), 10)
        self.assertEqual(self._query('SELECT "gyroADC[0]" FROM raw.flight_samples '
                                     "WHERE source_file = 'numbered.csv'"), [("-3.5",)])

    # Rupert - Created function, checks blanks fall back per row and missing signals stay unknown
    def test_blank_and_missing_fields(self):
        self._write("partial.csv", ["time_us", "gyro_roll", "gyroADC[0]", "gyroUnfilt[1]"],
                    [["0", " \t\n ", "7.5", "99"], ["500", "2.5", "8.5", "88"]])
        self._stage()
        self.assertEqual(self._query("SELECT gyro_roll, gyro_pitch, setpoint_roll, motor_0 "
                                     "FROM staging.stg_flight_samples ORDER BY time_us"),
                         [(7.5, None, None, None), (2.5, None, None, None)])

    # Rupert - Created function, checks invalid text fails the rebuild without replacing the good table
    def test_invalid_number_preserves_previous_table(self):
        self._write("good.csv", ["time_us", "gyro_roll"], [["0", "1.5"]])
        self._stage()
        self._write("bad.csv", ["time_us", "gyro_roll"], [["500", "broken"]])
        self._stage(succeeds=False)
        self.assertEqual(self._query("SELECT gyro_roll FROM staging.stg_flight_samples"), [(1.5,)])
        self.assertEqual(self._query("SELECT count(*) FROM raw.flight_samples"), [(2,)])

    # Rupert - Created function, checks a later numbered log is picked up after the raw schema grows
    def test_rerun_after_new_alias_arrives(self):
        self._write("first.csv", ["time_us", "gyro_roll"], [["0", "1.5"]])
        self._stage()
        self._write("second.csv", ["time (us)", "gyroADC[0]"], [["500", "2.5"]])
        self._stage()
        self.assertEqual(self._query("SELECT time_us, gyro_roll FROM staging.stg_flight_samples "
                                     "ORDER BY source_file"), [(0, 1.5), (500, 2.5)])


if __name__ == "__main__":
    unittest.main()
