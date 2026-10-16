/*
stg_flight_samples.sql - Types and normalises the raw flight samples.

Keeps one row per raw sample and its source file, with the generator's names
for both named and numbered decoded fields. Times are microseconds and gyro
and setpoint values are degrees per second. Motor values keep their original
protocol range. Unfiltered gyro readings are a different signal and stay out.

 - retain source_file so samples from different flights remain separate
 - cast time_us to BIGINT and the sensor fields to DOUBLE
 - leave absent or blank optional readings as NULL

Author: Rupert
*/

{% set samples = source('raw', 'flight_samples') %}
{% set columns = adapter.get_columns_in_relation(samples) if execute else [] %}

select
    source_file,
    {{ sample_value(columns, ['time_us', 'time (us)', 'time'], 'bigint') }} as time_us,
    {% for axis in ['roll', 'pitch', 'yaw'] %}
    {{ sample_value(columns, ['gyro_' ~ axis, 'gyroADC[' ~ loop.index0 ~ ']',
                              'gyro[' ~ loop.index0 ~ ']'], 'double') }} as gyro_{{ axis }},
    {{ sample_value(columns, ['setpoint_' ~ axis, 'setpoint[' ~ loop.index0 ~ ']'], 'double') }} as setpoint_{{ axis }},
    {% endfor %}
    {% for motor in range(4) %}
    {{ sample_value(columns, ['motor_' ~ motor, 'motor[' ~ motor ~ ']',
                              'motor' ~ motor], 'double') }} as motor_{{ motor }}{{ ',' if not loop.last }}
    {% endfor %}
from {{ samples }}
