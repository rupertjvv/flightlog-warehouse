# flightlog-warehouse

A batch ELT pipeline that turns decoded FPV blackbox logs into a DuckDB warehouse I can query
across flights. A Python step loads the raw CSVs, dbt types them and builds the marts, dbt tests
check them, and a Prefect flow runs the whole thing. It comes with a generator for synthetic logs,
so it runs without a drone.

[betaflight-tune-kit](https://github.com/rupertjvv/betaflight-tune-kit) reads one log and tells you
about that flight. This keeps every log, so I can ask whether the noise went up after a prop change
or whether last month's tune tracked the sticks better.

## Layout

 - raw CSVs go in `data/raw/` and are never changed. `tools/ingest.py` loads each new one into
   `raw.flight_samples` as text and records its hash, so a second run skips it
 - `stg_flight_samples` types the samples and renames numbered headers to the generator's names,
   so `gyroADC[0]` becomes `gyro_roll`
 - `dim_flight` has one row per flight, `fct_flight_samples` one row per loop iteration, and
   `fct_flight_metrics` one row per flight with gyro noise, tracking error and motor saturation
 - `flows/refresh.py` runs the ingest, `dbt run` and `dbt test` as one Prefect flow, and skips dbt
   when there are no new logs and the last run's checks passed

## Running it

Install the requirements into a Python 3.11 or newer venv, then:

```
make sample-data   # eight synthetic 20 s flights at 2 kHz into data/raw/
make pipeline      # load them, build the marts and run the 29 data checks
make test          # the 32 unit, dbt and flow tests
```

`make pipeline` on the sample flights logs, among the Prefect lines:

```
Loaded 8 new logs (320000 rows), 0 already in the warehouse
dbt run: PASS=4 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=4
dbt test: PASS=29 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=29
```

`docker build -t flightlog-warehouse . && docker run --rm flightlog-warehouse` does the same from
an empty container, which is what CI runs.

## Decisions

 - The raw layer keeps every value as the text the log wrote, and dbt does the typing. A value that
   will not convert fails the staging build and leaves the previous table in place, and the raw
   copy can always be rebuilt from. The cost is that nothing catches it until the dbt step.
 - The marts are rebuilt in full each time. The eight sample flights rebuild in under three seconds
   on my laptop, and a full rebuild cannot drift from the raw layer. A few seasons of real logs
   would be the point to make them incremental.
 - Noise is the RMS of the gyro after a 20 ms moving average comes off. betaflight-tune-kit takes
   the RMS about the mean, which over a whole flight mostly measures how hard it was flown.
 - The metric tests run small hand-written logs through the real dbt build, such as a 300 Hz tone
   of known size or motors pinned for a set share of samples, so each metric is checked against
   an answer worked out by hand. The sample flights come from a seeded generator, with a simplified
   set of the columns `blackbox_decode` writes and the axes named rather than numbered.

Rupert van Vuuren. BEng Electrical and Electronic Engineering, Stellenbosch University.
