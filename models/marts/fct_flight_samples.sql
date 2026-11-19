/*
fct_flight_samples.sql - One row per logged loop iteration, tied to its flight.

Carries every staging sample through unchanged, with the flight key in place
of the file name and the time since that flight's first sample.

 - flight_id joins each sample to dim_flight
 - elapsed_s counts from the flight's first sample, so every flight starts at zero
 - gyro and setpoint in degrees per second, motors in their protocol's range

Author: Rupert
*/

select
    f.flight_id,
    s.time_us,
    (s.time_us - f.started_us) / 1e6 as elapsed_s,
    s.gyro_roll,
    s.gyro_pitch,
    s.gyro_yaw,
    s.setpoint_roll,
    s.setpoint_pitch,
    s.setpoint_yaw,
    s.motor_0,
    s.motor_1,
    s.motor_2,
    s.motor_3
from {{ ref('stg_flight_samples') }} as s
join {{ ref('dim_flight') }} as f
    on s.source_file = f.source_file
