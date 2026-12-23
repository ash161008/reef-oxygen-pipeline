-- The daily table must account for every hourly row, and its status must fit its counts.
with hourly as (
    select station_id, measurement_date, count(*) as reported_hours
    from {{ ref('fct_environment_hourly') }}
    group by station_id, measurement_date
)

select station_id, measurement_date, daily.day_status, daily.reported_hours, hourly.reported_hours as hourly_rows
from {{ ref('fct_environment_daily') }} as daily
full join hourly using (station_id, measurement_date)
where daily.reported_hours is distinct from coalesce(hourly.reported_hours, 0)
    or (daily.day_status = 'received') != (daily.reported_hours > 0)
    or daily.reported_hours > 24
    or daily.valid_oxygen_hours > daily.reported_hours
    or daily.low_oxygen_hours > daily.valid_oxygen_hours
