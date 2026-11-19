/*
dim_flight.sql - One row per logged flight, keyed on its source file.

Each decoded CSV is one flight, so the flight key is a hash of the file name.
That keeps a flight's key the same across rebuilds, whatever order the files
were loaded in. Real logs count time from when the flight controller powered
up, so the duration runs from the first sample to the last rather than from
zero.

 - flight_id, the key fct_flight_samples joins on
 - sample count, first and last sample time, duration and mean sample rate

Author: Rupert
*/

select
    md5(source_file) as flight_id,
    source_file,
    count(*) as sample_count,
    min(time_us) as started_us,
    max(time_us) as ended_us,
    (max(time_us) - min(time_us)) / 1e6 as duration_s,
    -- mean over the whole log, so dropped frames show up as a lower rate.
    -- a one sample log has no duration, and gets no rate rather than a divide by zero
    (count(time_us) - 1) / nullif((max(time_us) - min(time_us)) / 1e6, 0) as sample_rate_hz
from {{ ref('stg_flight_samples') }}
group by source_file
