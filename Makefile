# Makefile - Shortcuts for the sample logs, raw ingest, staging tables, marts and flow.
#
# Author: Rupert
#
# Changes made: [Rupert]
#  - added the dbt staging target and an overridable Python command
#  - added the marts target, and kept stage to the staging models
#  - added the check target for the dbt data checks
#  - added the pipeline target for the Prefect flow

PYTHON ?= python3
DBT ?= dbt

.PHONY: sample-data ingest stage marts check pipeline test clean

sample-data:  ## Generate synthetic flight logs into data/raw/
	$(PYTHON) tools/generate_sample_logs.py --out data/raw

ingest:  ## Load new logs from data/raw/ into the DuckDB warehouse
	$(PYTHON) tools/ingest.py --raw data/raw --warehouse data/warehouse.duckdb

stage:  ## Type and normalise the ingested samples with dbt
	$(DBT) run --profiles-dir . --select staging

marts: stage  ## Build the flight and sample tables on top of staging
	$(DBT) run --profiles-dir . --select marts

check: marts  ## Run the dbt data checks on staging and the marts
	$(DBT) test --profiles-dir .

pipeline:  ## Load new logs, then rebuild and check the marts, as one Prefect flow
	$(PYTHON) flows/refresh.py --raw data/raw --warehouse data/warehouse.duckdb

test:  ## Run the test suite
	$(PYTHON) -m unittest discover -s tests

clean:  ## Remove generated sample logs
	rm -f data/raw/*.csv
