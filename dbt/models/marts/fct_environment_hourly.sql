-- One row per station and hour that has a current reading.
-- Joining on delivery_id also keeps out readings from interrupted runs: their deliveries are not in
-- the manifest.
select
    readings.station_id,
    readings.measured_at_utc,
    readings.measured_at_utc::date as measurement_date,
    readings.oxygen_mg_l,
    readings.oxygen_mg_l < {{ var('low_oxygen_mg_l') }} as is_low_oxygen,
    readings.temperature_c,
    readings.salinity_psu,
    readings.nitrate_umol_l,
    current_delivery.revision,
    readings.delivery_id
from {{ ref('stg_readings') }} as readings
inner join {{ ref('int_current_deliveries') }} as current_delivery
    using (delivery_id)
