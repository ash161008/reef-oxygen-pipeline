-- No reading may come from a revision that a higher accepted one has replaced or withdrawn.
-- This looks at the manifest directly, so it catches a mistake in int_current_deliveries.
select hourly.station_id, hourly.measured_at_utc, hourly.revision, delivery.revision as newer_revision
from {{ ref('fct_environment_hourly') }} as hourly
inner join {{ ref('stg_deliveries') }} as delivery
    on delivery.station_id = hourly.station_id
    and delivery.measurement_date = hourly.measurement_date
    and delivery.revision > hourly.revision
