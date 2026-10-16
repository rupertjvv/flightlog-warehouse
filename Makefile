# Makefile - Shortcuts for the sample logs, raw ingest and typed staging tables.
#
# Author: Rupert
#
# Changes made: [Rupert]
#  - added the dbt staging target and an overridable Python command

PYTHON ?= python3
DBT ?= dbt

.PHONY: sample-data ingest stage test clean

sample-data:  ## Generate synthetic flight logs into data/raw/
	$(PYTHON) tools/generate_sample_logs.py --out data/raw

ingest:  ## Load new logs from data/raw/ into the DuckDB warehouse
	$(PYTHON) tools/ingest.py --raw data/raw --warehouse data/warehouse.duckdb

stage:  ## Type and normalise the ingested samples with dbt
	$(DBT) run --profiles-dir .

test:  ## Run the test suite
	$(PYTHON) -m unittest discover -s tests

clean:  ## Remove generated sample logs
	rm -f data/raw/*.csv
