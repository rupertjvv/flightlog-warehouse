"""
ingest.py - Loads the raw blackbox CSVs into the DuckDB warehouse.

This is the raw layer. Every CSV in data/raw/ lands in raw.flight_samples
with each value kept as the text the log wrote, tagged with the file it came
from. Nothing is renamed or typed here. That belongs to the layer built
on top, and keeping the raw copy untouched means that layer can always be
rebuilt from it.

Running it twice is safe. raw.loaded_files records the name, a hash and the row
count of every file it has loaded, so a second run only picks up new files. A
logged flight never changes, so a loaded file whose hash no longer matches
stops the run rather than being loaded a second time.

It has five parts:
 - connect() opens the warehouse and creates the raw tables
 - file_hash() fingerprints a CSV
 - load_file() lands one CSV and records it in a single transaction
 - ingest() loads every new CSV in a folder
 - main() is the command line wrapper the Makefile calls

Author: Rupert
"""

import argparse
import glob
import hashlib
import os

import duckdb

# every column comes in as text, exactly as the log wrote it. The comma is set
# rather than guessed, because on a short file with a broken row the guess can
# settle on no delimiter at all and read each whole line as one column
READ_CSV = "read_csv(?, header = true, all_varchar = true, delim = ',')"


# Rupert - Created function, opens the warehouse file and creates the raw schema if it is new
def connect(path):
    con = duckdb.connect(path)
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    con.execute("""
        CREATE TABLE IF NOT EXISTS raw.loaded_files (
            file_name VARCHAR PRIMARY KEY,
            sha256    VARCHAR NOT NULL,
            row_count BIGINT NOT NULL,
            loaded_at TIMESTAMP NOT NULL DEFAULT current_timestamp
        )""")
    # starts with just the file name, the log columns are added as they first turn up
    con.execute("CREATE TABLE IF NOT EXISTS raw.flight_samples (source_file VARCHAR NOT NULL)")
    return con


# Rupert - Created function, sha256 of a file, read in chunks so a long log is never all in memory
def file_hash(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


# Rupert - Created function, lands one CSV in raw.flight_samples and records it, returns the row count
def load_file(con, path):
    name = os.path.basename(path)
    digest = file_hash(path)

    # one transaction, so a failure part way leaves neither the rows nor the record behind
    con.execute("BEGIN TRANSACTION")
    try:
        # firmware versions log different fields, so add any column the table has not seen yet
        known = {row[0].lower() for row in con.execute("DESCRIBE raw.flight_samples").fetchall()}
        columns = [col[0] for col in con.execute("SELECT * FROM %s LIMIT 0" % READ_CSV, [path]).description]
        for column in columns:
            if column.lower() not in known:
                con.execute('ALTER TABLE raw.flight_samples ADD COLUMN "%s" VARCHAR'
                            % column.replace('"', '""'))

        # by name, so a log with its columns in a different order still lines up
        (rows,) = con.execute("INSERT INTO raw.flight_samples BY NAME SELECT ? AS source_file, * FROM %s"
                              % READ_CSV, [name, path]).fetchone()
        con.execute("INSERT INTO raw.loaded_files (file_name, sha256, row_count) VALUES (?, ?, ?)",
                    [name, digest, rows])
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    return rows


# Rupert - Created function, loads every CSV in raw_dir the warehouse has not seen, returns (loaded, skipped, rows)
def ingest(raw_dir, warehouse):
    con = connect(warehouse)
    try:
        seen = dict(con.execute("SELECT file_name, sha256 FROM raw.loaded_files").fetchall())
        loaded = skipped = rows = 0
        for path in sorted(glob.glob(os.path.join(raw_dir, "*.csv"))):
            name = os.path.basename(path)
            if name in seen:
                # a different hash means the raw copy was edited after it was loaded
                if file_hash(path) != seen[name]:
                    raise ValueError("%s has changed since it was loaded" % name)
                skipped += 1
                continue
            rows += load_file(con, path)
            loaded += 1
    finally:
        con.close()
    return loaded, skipped, rows


# Rupert - Created function, command line options for the ingest step
def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Load raw blackbox CSVs into the DuckDB warehouse.")
    parser.add_argument("--raw", default="data/raw", help="folder of raw CSVs")
    parser.add_argument("--warehouse", default="data/warehouse.duckdb",
                        help="DuckDB file to load into")
    args = parser.parse_args(argv)

    loaded, skipped, rows = ingest(args.raw, args.warehouse)
    print("Loaded %d new logs (%d rows), %d already in the warehouse" % (loaded, rows, skipped))


if __name__ == "__main__":
    main()
