/*
fct_flight_metrics.sql - Noise, tracking error and motor saturation for each flight.

One row per flight, with each measure split by axis where it has one. These
are the measures betaflight-tune-kit reports for a single log, worked out here
for every flight in the warehouse.

 - gyro_noise_rms_<axis>, the RMS of the gyro once its 20 ms moving average is
   taken off, which leaves the motor noise above about 50 Hz
 - tracking_error_mean_<axis> and tracking_error_p95_<axis>, the size of gyro
   minus setpoint as a mean and a 95th percentile
 - motor_protocol and motor_saturation_pct, the share of motor samples at 97
   percent of the protocol's range or above

Author: Rupert
*/

{% set axes = ['roll', 'pitch', 'yaw'] %}

with samples as (
    select * from {{ ref('fct_flight_samples') }}
),

-- bftune's rms is taken about the mean, so over a whole flight it mostly
-- measures how hard the quad was flown. taking off a 20 ms moving average
-- first leaves the motor noise, since motor frequencies sit well above 50 Hz
movement as (
    select
        *,
        {% for axis in axes %}
        avg(gyro_{{ axis }}) over flight_window as gyro_{{ axis }}_movement{{ ',' if not loop.last }}
        {% endfor %}
    from samples
    window flight_window as (
        partition by flight_id order by time_us
        range between 10000 preceding and 10000 following   -- 10 ms either side, in microseconds
    )
),

axis_metrics as (
    select
        flight_id,
        {% for axis in axes %}
        sqrt(avg(power(gyro_{{ axis }} - gyro_{{ axis }}_movement, 2))) as gyro_noise_rms_{{ axis }},
        avg(abs(gyro_{{ axis }} - setpoint_{{ axis }})) as tracking_error_mean_{{ axis }},
        quantile_cont(abs(gyro_{{ axis }} - setpoint_{{ axis }}), 0.95) as tracking_error_p95_{{ axis }}{{ ',' if not loop.last }}
        {% endfor %}
    from movement
    group by flight_id
),

-- one row per motor sample, with absent motors dropped
motor_samples as (
    select flight_id, motor_output
    from samples
    unpivot (motor_output for motor in (motor_0, motor_1, motor_2, motor_3))
),

-- judged against the protocol's own range, so the busiest moment of a flight
-- does not count as pinned. a log that stays inside 1000 to 2000 is taken as
-- PWM, since DShot idles well below 1000
motor_ranges as (
    select
        flight_id,
        case when min(motor_output) < 1000 or max(motor_output) > 2000
             then 'dshot' else 'pwm' end as motor_protocol
    from motor_samples
    group by flight_id
),

-- each motor output as a fraction of its protocol's range, DShot 48 to 2047
-- and PWM 1000 to 2000
motor_fractions as (
    select
        m.flight_id,
        r.motor_protocol,
        case when r.motor_protocol = 'dshot'
             then (m.motor_output - 48) / (2047 - 48)
             else (m.motor_output - 1000) / (2000 - 1000)
        end as motor_fraction
    from motor_samples as m
    join motor_ranges as r
        on m.flight_id = r.flight_id
),

saturation as (
    select
        flight_id,
        motor_protocol,
        100.0 * avg(case when motor_fraction >= 0.97 then 1 else 0 end) as motor_saturation_pct
    from motor_fractions
    group by flight_id, motor_protocol
)

select
    f.flight_id,
    {% for axis in axes %}
    a.gyro_noise_rms_{{ axis }},
    a.tracking_error_mean_{{ axis }},
    a.tracking_error_p95_{{ axis }},
    {% endfor %}
    s.motor_protocol,
    s.motor_saturation_pct
from {{ ref('dim_flight') }} as f
left join axis_metrics as a
    on f.flight_id = a.flight_id
left join saturation as s
    on f.flight_id = s.flight_id
