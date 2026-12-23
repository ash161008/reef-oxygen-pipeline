-- One row per station and hour that has a current reading.
--
-- Joining on delivery_id also keeps out readings from interrupted runs: their deliveries are not in
-- the manifest.
--
-- Incremental: readings whose delivery has been replaced or withdrawn are deleted, and so are those
-- marked with an old threshold. Then readings from deliveries that are not here are added. This compares the table with the manifest, not
-- with the time of the last run, so a run that stopped halfway is repaired by the next one.
{{ config(
    materialized='incremental',
    incremental_strategy='append',
    on_schema_change='fail',
    pre_hook="{{ delete_replaced_readings() }}"
) }}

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
    readings.delivery_id,
    {{ run_time() }} as updated_at_utc
from {{ ref('stg_readings') }} as readings
inner join {{ ref('int_current_deliveries') }} as current_delivery
    using (delivery_id)
{% if is_incremental() %}
where readings.delivery_id not in (select delivery_id from {{ this }})
{% endif %}
