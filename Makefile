# Makefile - Shortcuts for making and clearing the sample flight logs.
#
# Author: Rupert

.PHONY: sample-data clean

sample-data:  ## Generate synthetic flight logs into data/raw/
	python tools/generate_sample_logs.py --out data/raw

clean:  ## Remove generated sample logs
	rm -f data/raw/*.csv
