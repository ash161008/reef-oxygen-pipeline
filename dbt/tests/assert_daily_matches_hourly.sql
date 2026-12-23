-- The daily table must say the same as the hourly rows, and its status must fit its counts. Low hours
-- are counted from the oxygen values, so a flag set by an old threshold is caught too.
with hourly as (
    select
        station_id,
        measurement_date,
        count(*) as reported_hours,
        count(oxygen_mg_l) as valid_oxygen_hours,
        count(*) filter (where oxygen_mg_l < {{ var('low_oxygen_mg_l') }}) as low_oxygen_hours,
        min(oxygen_mg_l) as min_oxygen_mg_l
    from {{ ref('fct_environment_hourly') }}
    group by station_id, measurement_date
)

select station_id, measurement_date, daily.*, hourly.*
from {{ ref('fct_environment_daily') }} as daily
full join hourly using (station_id, measurement_date)
where daily.reported_hours is distinct from coalesce(hourly.reported_hours, 0)
    or daily.valid_oxygen_hours is distinct from coalesce(hourly.valid_oxygen_hours, 0)
    or daily.low_oxygen_hours is distinct from coalesce(hourly.low_oxygen_hours, 0)
    or daily.min_oxygen_mg_l is distinct from hourly.min_oxygen_mg_l
    or (daily.day_status = 'received') != (daily.reported_hours > 0)
    or daily.reported_hours > 24
