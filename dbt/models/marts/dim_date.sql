-- Every date from the first to the last expected by any station.
with dates as (
    select unnest(generate_series(min(first_date), max(last_date), interval 1 day))::date as date_day
    from {{ ref('stg_stations') }}
)

select
    date_day,
    year(date_day) as year,
    month(date_day) as month,
    monthname(date_day) as month_name,
    day(date_day) as day_of_month,
    isodow(date_day) as iso_day_of_week,
    dayname(date_day) as day_name,
    isodow(date_day) >= 6 as is_weekend
from dates
