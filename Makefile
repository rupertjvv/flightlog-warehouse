# Makefile - Shortcuts for the sample flight logs, the ingest step and the test suite.
#
# Author: Rupert

.PHONY: sample-data ingest test clean

sample-data:  ## Generate synthetic flight logs into data/raw/
	python tools/generate_sample_logs.py --out data/raw

ingest:  ## Load new logs from data/raw/ into the DuckDB warehouse
	python tools/ingest.py --raw data/raw --warehouse data/warehouse.duckdb

test:  ## Run the test suite
	python -m unittest discover -s tests

clean:  ## Remove generated sample logs
	rm -f data/raw/*.csv
