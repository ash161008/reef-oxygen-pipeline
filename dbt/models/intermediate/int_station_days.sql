-- Every day each station should have reported, and what happened to it.
with expected as (
    select
        station_id,
        unnest(generate_series(first_date, last_date, interval 1 day))::date as measurement_date
    from {{ ref('stg_stations') }}
)

select
    expected.station_id,
    expected.measurement_date,
    case
        when current_delivery.delivery_id is null then 'never_sent'
        when current_delivery.rows_stored = 0 then 'withdrawn'
        else 'received'
    end as day_status
from expected
left join {{ ref('int_current_deliveries') }} as current_delivery
    using (station_id, measurement_date)
