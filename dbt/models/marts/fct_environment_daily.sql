-- One row for every station and expected date, even when there is no data.
--
-- Incremental: a day is rebuilt when its status or its current delivery differs from what this
-- table holds, or when its hourly rows are newer than its row here. Every changed day produces a row, including withdrawn ones, so delete+insert always
-- replaces the old row.
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['station_id', 'measurement_date'],
    on_schema_change='fail',
    pre_hook="{{ delete_unexpected_days() }}"
) }}

with days as (
    select station_id, measurement_date, day_status, delivery_id
    from {{ ref('int_station_days') }}
    {% if is_incremental() %}
    except
    select station_id, measurement_date, day_status, delivery_id
    from {{ this }}
    union
    select days.station_id, days.measurement_date, days.day_status, days.delivery_id
    from {{ ref('int_station_days') }} as days
    inner join {{ this }} as old using (station_id, measurement_date)
    inner join (
        select station_id, measurement_date, max(updated_at_utc) as updated_at_utc
        from {{ ref('fct_environment_hourly') }}
        group by station_id, measurement_date
    ) as hourly using (station_id, measurement_date)
    where hourly.updated_at_utc > old.updated_at_utc
    {% endif %}
)

select
    days.station_id,
    days.measurement_date,
    days.day_status,
    count(hourly.measured_at_utc)::integer as reported_hours,
    count(hourly.oxygen_mg_l)::integer as valid_oxygen_hours,
    (count(*) filter (where hourly.is_low_oxygen))::integer as low_oxygen_hours,
    round(avg(hourly.oxygen_mg_l), 3) as mean_oxygen_mg_l,
    min(hourly.oxygen_mg_l) as min_oxygen_mg_l,
    round(avg(hourly.temperature_c), 3) as mean_temperature_c,
    round(avg(hourly.salinity_psu), 3) as mean_salinity_psu,
    round(avg(hourly.nitrate_umol_l), 4) as mean_nitrate_umol_l,
    days.delivery_id,
    {{ run_time() }} as updated_at_utc
from days
left join {{ ref('fct_environment_hourly') }} as hourly
    using (station_id, measurement_date)
group by days.station_id, days.measurement_date, days.day_status, days.delivery_id
