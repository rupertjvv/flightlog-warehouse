"""
test_generate_sample_logs.py - Tests for the synthetic sample log generator.

Each test writes into its own temporary folder and reads the CSVs back, so
nothing lands in data/raw/.

It checks:
 - one file per flight
 - the header and the number of rows
 - the same seed giving the same file
 - motor values staying inside the DShot range
 - time only ever going forward

Author: Rupert
"""

import csv
import os
import sys
import tempfile
import unittest

# let the tests import tools/ without installing anything
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tools import generate_sample_logs as gen


class TestGenerate(unittest.TestCase):

    # Rupert - Created function, checks one CSV is written per flight
    def test_writes_one_file_per_flight(self):
        with tempfile.TemporaryDirectory() as tmp:
            paths = gen.generate(tmp, flights=3, duration_s=0.5, sample_rate_hz=500)
            self.assertEqual(len(paths), 3)
            for path in paths:
                self.assertTrue(os.path.exists(path))

    # Rupert - Created function, checks the columns and that one second at 500 Hz gives 500 rows
    def test_header_and_row_count(self):
        with tempfile.TemporaryDirectory() as tmp:
            [path] = gen.generate(tmp, flights=1, duration_s=1.0, sample_rate_hz=500)
            with open(path, newline="") as handle:
                reader = csv.DictReader(handle)
                self.assertEqual(reader.fieldnames, list(gen.FIELDNAMES))
                rows = list(reader)
            self.assertEqual(len(rows), 500)  # 1.0 s * 500 Hz

    # Rupert - Created function, checks two runs with the same seed write identical files
    def test_deterministic_for_a_given_seed(self):
        with tempfile.TemporaryDirectory() as first, \
                tempfile.TemporaryDirectory() as second:
            [a] = gen.generate(first, flights=1, seed=7,
                               duration_s=0.5, sample_rate_hz=400)
            [b] = gen.generate(second, flights=1, seed=7,
                               duration_s=0.5, sample_rate_hz=400)
            with open(a) as fa, open(b) as fb:
                self.assertEqual(fa.read(), fb.read())

    # Rupert - Created function, checks every motor value sits between 0 and DSHOT_MAX
    def test_motor_values_stay_in_dshot_range(self):
        with tempfile.TemporaryDirectory() as tmp:
            [path] = gen.generate(tmp, flights=1, duration_s=0.5, sample_rate_hz=500)
            with open(path, newline="") as handle:
                for row in csv.DictReader(handle):
                    for index in range(gen.MOTORS):
                        value = float(row["motor_%d" % index])
                        self.assertGreaterEqual(value, 0.0)
                        self.assertLessEqual(value, gen.DSHOT_MAX)

    # Rupert - Created function, checks timestamps start at zero and every row is later than the last
    def test_time_increases_monotonically(self):
        with tempfile.TemporaryDirectory() as tmp:
            [path] = gen.generate(tmp, flights=1, duration_s=0.5, sample_rate_hz=500)
            with open(path, newline="") as handle:
                times = [int(row["time_us"]) for row in csv.DictReader(handle)]
            # a set drops repeats, so this also fails on two rows with the same time
            self.assertEqual(times, sorted(set(times)))
            self.assertEqual(times[0], 0)


if __name__ == "__main__":
    unittest.main()
