# Makefile - Shortcuts for the sample flight logs and the test suite.
#
# Author: Rupert

.PHONY: sample-data test clean

sample-data:  ## Generate synthetic flight logs into data/raw/
	python tools/generate_sample_logs.py --out data/raw

test:  ## Run the test suite
	python -m unittest discover -s tests

clean:  ## Remove generated sample logs
	rm -f data/raw/*.csv
