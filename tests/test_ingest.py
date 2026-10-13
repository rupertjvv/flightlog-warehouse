"""
test_ingest.py - Tests for loading the raw logs into the DuckDB warehouse.

Each test generates a few short flights and loads them into a warehouse in its
own temporary folder, so nothing touches data/raw/ or a real warehouse file.

It checks:
 - every row of every file lands, tagged with its file
 - values land as the exact text in the CSV
 - a second run loads nothing
 - a file added later is picked up on its own
 - a loaded file that has changed stops the run
 - a malformed file stops the run and leaves nothing of itself behind
 - a log with an extra field adds a column for it

Author: Rupert
"""

import csv
import os
import sys
import tempfile
import unittest

import duckdb

# let the tests import tools/ without installing anything
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tools import generate_sample_logs as gen
from tools import ingest


class TestIngest(unittest.TestCase):

    # Rupert - Created function, a fresh raw folder and warehouse path for each test
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.raw = os.path.join(self._tmp.name, "raw")
        self.warehouse = os.path.join(self._tmp.name, "warehouse.duckdb")

    # Rupert - Created function, removes the temporary folder after each test
    def tearDown(self):
        self._tmp.cleanup()

    # Rupert - Created function, writes short flights of 100 rows each so the tests stay quick
    def _flights(self, count):
        return gen.generate(self.raw, flights=count, duration_s=0.5, sample_rate_hz=200)

    # Rupert - Created function, runs one query against the warehouse and returns its rows
    def _query(self, sql):
        con = duckdb.connect(self.warehouse, read_only=True)
        try:
            return con.execute(sql).fetchall()
        finally:
            con.close()

    # Rupert - Created function, checks every row of every file lands and is tagged with its file
    def test_loads_every_row(self):
        self._flights(3)
        self.assertEqual(ingest.ingest(self.raw, self.warehouse), (3, 0, 300))
        counts = self._query("SELECT source_file, count(*) FROM raw.flight_samples "
                             "GROUP BY source_file ORDER BY source_file")
        self.assertEqual(counts, [("flight_000.csv", 100), ("flight_001.csv", 100),
                                  ("flight_002.csv", 100)])

    # Rupert - Created function, checks every column is text and the first row matches the CSV exactly
    def test_values_land_untouched(self):
        [path] = self._flights(1)
        ingest.ingest(self.raw, self.warehouse)
        types = self._query("SELECT DISTINCT data_type FROM information_schema.columns "
                            "WHERE table_schema = 'raw' AND table_name = 'flight_samples'")
        self.assertEqual(types, [("VARCHAR",)])

        with open(path, newline="") as handle:
            first = next(csv.DictReader(handle))
        # a table keeps no row order of its own, so sort on time to find the first row
        [stored] = self._query("SELECT %s FROM raw.flight_samples ORDER BY CAST(time_us AS BIGINT) LIMIT 1"
                               % ", ".join(gen.FIELDNAMES))
        self.assertEqual(list(stored), [first[name] for name in gen.FIELDNAMES])

    # Rupert - Created function, checks a second run skips every file and adds no rows
    def test_second_run_loads_nothing(self):
        self._flights(2)
        ingest.ingest(self.raw, self.warehouse)
        self.assertEqual(ingest.ingest(self.raw, self.warehouse), (0, 2, 0))
        self.assertEqual(self._query("SELECT count(*) FROM raw.flight_samples"), [(200,)])

    # Rupert - Created function, checks a log added after the first run is loaded on its own
    def test_new_file_loaded_incrementally(self):
        self._flights(2)
        ingest.ingest(self.raw, self.warehouse)
        # the same seed rewrites the first two files byte for byte, so only the third is new
        self._flights(3)
        self.assertEqual(ingest.ingest(self.raw, self.warehouse), (1, 2, 100))
        self.assertEqual(self._query("SELECT count(*) FROM raw.loaded_files"), [(3,)])

    # Rupert - Created function, checks a loaded file that has since been edited stops the run
    def test_changed_file_is_refused(self):
        [path] = self._flights(1)
        ingest.ingest(self.raw, self.warehouse)
        with open(path, "a") as handle:
            handle.write(",".join(["1"] * len(gen.FIELDNAMES)) + "\n")
        with self.assertRaises(ValueError):
            ingest.ingest(self.raw, self.warehouse)
        self.assertEqual(self._query("SELECT count(*) FROM raw.flight_samples"), [(100,)])

    # Rupert - Created function, checks a broken file stops the run but the good file before it stays loaded
    def test_malformed_file_leaves_nothing(self):
        self._flights(1)
        # sorts after flight_000.csv, and its last row is one field short
        with open(os.path.join(self.raw, "flight_zzz.csv"), "w") as handle:
            handle.write("time_us,gyro_roll,gyro_pitch\n0,1.5,2.5\n500,1.6,2.6\n1000,1.7\n")
        with self.assertRaises(duckdb.Error):
            ingest.ingest(self.raw, self.warehouse)
        self.assertEqual(self._query("SELECT file_name FROM raw.loaded_files"), [("flight_000.csv",)])
        self.assertEqual(self._query("SELECT count(*) FROM raw.flight_samples"), [(100,)])

    # Rupert - Created function, checks a log with a field the others lack adds a column for it
    def test_extra_column_is_added(self):
        self._flights(1)
        ingest.ingest(self.raw, self.warehouse)
        # a newer firmware logging one more field, here the battery voltage
        with open(os.path.join(self.raw, "flight_new.csv"), "w") as handle:
            handle.write("time_us,gyro_roll,vbat\n0,1.5,16.2\n")
        self.assertEqual(ingest.ingest(self.raw, self.warehouse), (1, 1, 1))
        self.assertEqual(self._query("SELECT gyro_roll, vbat FROM raw.flight_samples "
                                     "WHERE source_file = 'flight_new.csv'"), [("1.5", "16.2")])
        # the earlier flight never logged it, so its rows hold NULL there
        self.assertEqual(self._query("SELECT count(vbat) FROM raw.flight_samples "
                                     "WHERE source_file = 'flight_000.csv'"), [(0,)])


if __name__ == "__main__":
    unittest.main()
