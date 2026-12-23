-- Every day each station should have reported by now, and what happened to it.
with expected as (
    select
        station_id,
        unnest(
            generate_series(first_date, least(last_date, last_expected_date), interval 1 day)
        )::date as measurement_date
    from {{ ref('stg_stations') }}
    cross join {{ ref('stg_last_expected_date') }}
    -- Also leaves out every station when that date is null. least() alone would skip the null.
    where first_date <= last_expected_date
),

rejected as (
    select distinct station_id, measurement_date
    from {{ ref('stg_rejected_deliveries') }}
)

select
    expected.station_id,
    expected.measurement_date,
    case
        when current_delivery.rows_stored > 0 then 'received'
        when current_delivery.rows_stored = 0 then 'withdrawn'
        when rejected.station_id is not null then 'rejected_only'
        else 'never_sent'
    end as day_status,
    current_delivery.delivery_id
from expected
left join {{ ref('int_current_deliveries') }} as current_delivery
    using (station_id, measurement_date)
left join rejected
    using (station_id, measurement_date)
