"""
test_marts.py - Checks the flight and sample marts against small decoded logs.

Runs the real ingest and dbt steps against a temporary warehouse, the same way
as the staging tests, and checks what the marts add on top of staging:
 - one dim_flight row per log, with the rate the log was written at
 - samples timed from their own flight's first sample
 - a flight key that holds when a later log is loaded
 - a one sample log building without a rate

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

from tools import generate_sample_logs, ingest

DBT = Path(sys.executable).with_name("dbt")


class TestMarts(unittest.TestCase):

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

    # Rupert - Created function, loads the test logs and builds staging and the marts through the real dbt command
    def _build(self):
        ingest.ingest(str(self.raw), str(self.warehouse))
        env = os.environ.copy()
        env["FLIGHTLOG_WAREHOUSE_PATH"] = str(self.warehouse)
        result = subprocess.run(
            [str(DBT), "run", "--profiles-dir", str(PROJECT),
             "--project-dir", str(PROJECT), "--target-path", str(self.root / "target"),
             "--log-path", str(self.root / "logs")],
            env=env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    # Rupert - Created function, queries the finished warehouse after dbt closes its connection
    def _query(self, sql):
        with duckdb.connect(str(self.warehouse), read_only=True) as con:
            return con.execute(sql).fetchall()

    # Rupert - Created function, checks generated flights get one row each at the rate they were written
    def test_generated_flights(self):
        generate_sample_logs.generate(str(self.raw), flights=2, duration_s=1.0, sample_rate_hz=2000.0)
        self._build()
        flights = self._query("SELECT source_file, sample_count, duration_s, sample_rate_hz "
                              "FROM marts.dim_flight ORDER BY source_file")
        self.assertEqual([flight[:2] for flight in flights],
                         [("flight_000.csv", 2000), ("flight_001.csv", 2000)])
        for _, _, duration, rate in flights:
            # the last sample lands half a millisecond before the one second mark
            self.assertAlmostEqual(duration, 0.9995)
            self.assertAlmostEqual(rate, 2000.0)

        # every staging sample reaches the fact table and joins back to a flight
        self.assertEqual(self._query("SELECT count(*), count(DISTINCT s.flight_id), min(s.elapsed_s) "
                                     "FROM marts.fct_flight_samples AS s "
                                     "JOIN marts.dim_flight AS f ON s.flight_id = f.flight_id"),
                         [(4000, 2, 0.0)])
        self.assertEqual(self._query("SELECT table_schema, table_name FROM information_schema.tables "
                                     "WHERE table_schema IN ('staging', 'marts') ORDER BY ALL"),
                         [("marts", "dim_flight"), ("marts", "fct_flight_samples"),
                          ("staging", "stg_flight_samples")])

    # Rupert - Created function, checks a log that starts well after power up is timed from its first sample
    def test_samples_timed_from_flight_start(self):
        self._write("bench.csv", ["time (us)", "gyroADC[0]", "setpoint[0]", "motor[0]"],
                    [["5000000", "1.5", "2.0", "1000"],
                     ["5001000", "2.5", "3.0", "1100"],
                     ["5002000", "3.5", "4.0", "1200"],
                     ["5003000", "4.5", "5.0", "1300"]])
        self._build()
        ((count, started, ended, duration, rate),) = self._query(
            "SELECT sample_count, started_us, ended_us, duration_s, sample_rate_hz FROM marts.dim_flight")
        self.assertEqual((count, started, ended), (4, 5000000, 5003000))
        self.assertAlmostEqual(duration, 0.003)
        self.assertAlmostEqual(rate, 1000.0)
        self.assertEqual(self._query("SELECT elapsed_s, gyro_roll, setpoint_roll, motor_0, gyro_pitch "
                                     "FROM marts.fct_flight_samples ORDER BY time_us"),
                         [(0.0, 1.5, 2.0, 1000.0, None),
                          (0.001, 2.5, 3.0, 1100.0, None),
                          (0.002, 3.5, 4.0, 1200.0, None),
                          (0.003, 4.5, 5.0, 1300.0, None)])

    # Rupert - Created function, checks a flight keeps its key after a log that sorts before it is loaded
    def test_flight_key_survives_new_logs(self):
        self._write("second.csv", ["time_us", "gyro_roll"], [["0", "1.0"], ["500", "2.0"]])
        self._build()
        ((before,),) = self._query("SELECT flight_id FROM marts.dim_flight")
        self._write("first.csv", ["time_us", "gyro_roll"], [["0", "3.0"], ["500", "4.0"]])
        self._build()
        keys = dict(self._query("SELECT source_file, flight_id FROM marts.dim_flight"))
        self.assertEqual(keys["second.csv"], before)
        self.assertNotEqual(keys["first.csv"], before)
        self.assertEqual(self._query("SELECT flight_id, count(*) FROM marts.fct_flight_samples "
                                     "GROUP BY flight_id ORDER BY flight_id"),
                         sorted([(before, 2), (keys["first.csv"], 2)]))

    # Rupert - Created function, checks a one sample log gets no rate rather than failing the build
    def test_single_sample_flight(self):
        self._write("blip.csv", ["time_us", "gyro_roll"], [["2500", "1.0"]])
        self._build()
        self.assertEqual(self._query("SELECT sample_count, duration_s, sample_rate_hz FROM marts.dim_flight"),
                         [(1, 0.0, None)])
        self.assertEqual(self._query("SELECT time_us, elapsed_s FROM marts.fct_flight_samples"),
                         [(2500, 0.0)])


if __name__ == "__main__":
    unittest.main()
