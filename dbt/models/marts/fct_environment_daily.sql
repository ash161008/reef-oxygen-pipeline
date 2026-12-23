-- One row for every station and expected date, even when there is no data.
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
    round(avg(hourly.nitrate_umol_l), 4) as mean_nitrate_umol_l
from {{ ref('int_station_days') }} as days
left join {{ ref('fct_environment_hourly') }} as hourly
    using (station_id, measurement_date)
group by days.station_id, days.measurement_date, days.day_status
