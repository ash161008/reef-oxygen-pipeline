select station.station_id, dates.date_day
from {{ ref('dim_station') }} as station
inner join {{ ref('dim_date') }} as dates
    on dates.date_day between station.first_date and station.last_date
    and dates.date_day <= (select last_expected_date from {{ ref('stg_last_expected_date') }})
left join {{ ref('fct_environment_daily') }} as daily
    on daily.station_id = station.station_id
    and daily.measurement_date = dates.date_day
where daily.station_id is null
