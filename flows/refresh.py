"""
refresh.py - Prefect flow that loads new logs and rebuilds the warehouse.

Runs the ingest step, dbt run and dbt test in that order as one flow, so a
folder of new logs goes from CSV to checked marts in one command. The ingest
step already skips logs the warehouse has seen. The flow skips dbt as well
when nothing new came in, as long as the last run passed its checks with
every loaded log and all the marts are still there.

It has six parts:
 - load_new_logs() runs the ingest step as a task
 - needs_rebuild() checks the marts and the last passed check against the loaded logs
 - dbt() runs one dbt command against the warehouse
 - record_checked() notes how many logs the passing checks covered
 - refresh() is the flow itself
 - main() is the command line wrapper the Makefile calls

Author: Rupert

Changes made: [Rupert]
 - remembers when the checks pass, so a rerun after a failed check runs them again
"""

import argparse
import os
from pathlib import Path
import subprocess
import sys

import duckdb
from prefect import flow, get_run_logger, task

PROJECT = Path(__file__).resolve().parents[1]

# let the flow import tools/ when it is run as a script
sys.path.insert(0, str(PROJECT))

from tools import ingest

# the dbt installed beside this Python, so a venv uses its own copy
DBT = Path(sys.executable).with_name("dbt")

MARTS = ("dim_flight", "fct_flight_samples", "fct_flight_metrics")


# Rupert - Created function, loads every log the warehouse has not seen and returns how many were new
@task
def load_new_logs(raw_dir, warehouse):
    loaded, skipped, rows = ingest.ingest(raw_dir, warehouse)
    get_run_logger().info("Loaded %d new logs (%d rows), %d already in the warehouse",
                          loaded, rows, skipped)
    return loaded


# Rupert - Created function, true when the metrics mart is missing or has fewer flights than the raw layer
# Rupert - Restructured function, checks every mart is there and the last passed check covered every loaded log
@task
def needs_rebuild(warehouse):
    with duckdb.connect(warehouse, read_only=True) as con:
        tables = {row[0] for row in con.execute(
            "SELECT table_schema || '.' || table_name FROM information_schema.tables").fetchall()}
        if not {"marts." + mart for mart in MARTS} <= tables or "pipeline.last_checked" not in tables:
            return True
        # a run that failed in dbt run or dbt test never updated this, so it lags the loaded logs
        (behind,) = con.execute("SELECT (SELECT log_count FROM pipeline.last_checked) "
                                "< (SELECT count(*) FROM raw.loaded_files)").fetchone()
    return behind


# Rupert - Created function, runs dbt run or dbt test against the warehouse and fails the task if dbt does
@task
def dbt(command, warehouse):
    env = dict(os.environ, FLIGHTLOG_WAREHOUSE_PATH=os.path.abspath(warehouse))
    result = subprocess.run([str(DBT), command, "--no-use-colors",
                             "--profiles-dir", str(PROJECT), "--project-dir", str(PROJECT)],
                            env=env, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError("dbt %s failed:\n%s" % (command, result.stdout + result.stderr))
    # the last line is dbt's summary, e.g. "Done. PASS=29 WARN=0 ERROR=0 SKIP=0 ..."
    summary = result.stdout.strip().splitlines()[-1].split("Done.", 1)[-1].strip()
    get_run_logger().info("dbt %s: %s", command, summary)


# Rupert - Created function, records how many loaded logs the checks just passed on
@task
def record_checked(warehouse):
    with duckdb.connect(warehouse) as con:
        con.execute("CREATE SCHEMA IF NOT EXISTS pipeline")
        con.execute("CREATE OR REPLACE TABLE pipeline.last_checked AS "
                    "SELECT count(*) AS log_count, current_timestamp AS checked_at FROM raw.loaded_files")


# Rupert - Created function, loads new logs, then rebuilds and checks the marts if anything changed
@flow(name="refresh-warehouse")
def refresh(raw_dir="data/raw", warehouse="data/warehouse.duckdb", force=False):
    loaded = load_new_logs(raw_dir, warehouse)
    if not (loaded or force or needs_rebuild(warehouse)):
        get_run_logger().info("No new logs and the last checks passed, so dbt was skipped")
        return loaded, False
    dbt("run", warehouse)
    dbt("test", warehouse)
    record_checked(warehouse)
    return loaded, True


# Rupert - Created function, command line options for the flow
def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Load new flight logs into the warehouse and rebuild the marts.")
    parser.add_argument("--raw", default="data/raw", help="folder of raw CSVs")
    parser.add_argument("--warehouse", default="data/warehouse.duckdb",
                        help="DuckDB file to load into")
    parser.add_argument("--force", action="store_true",
                        help="rebuild and check the marts even with no new logs")
    args = parser.parse_args(argv)
    refresh(args.raw, args.warehouse, args.force)


if __name__ == "__main__":
    main()
