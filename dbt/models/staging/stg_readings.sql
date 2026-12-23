-- Every stored reading. Times become plain UTC timestamps, so results do not depend on the time
-- zone of the machine running the query.
--
-- There are no files to read until a delivery with readings is accepted. The empty table then has
-- the same column types.
{% set files = env_var('REEF_DATA', 'data') ~ '/ingested/readings/*/batch-*.parquet' %}
{% set has_files = execute and run_query("select count(*) from glob('" ~ files ~ "')").rows[0][0] > 0 %}
select
    station_id,
    measured_at at time zone 'UTC' as measured_at_utc,
    oxygen_mg_l,
    temperature_c,
    salinity_psu,
    nitrate_umol_l,
    delivery_id
{% if has_files or not execute %}
from {{ source('ingested', 'readings') }}
{% else %}
from (
    select
        null::varchar as station_id,
        null::timestamptz as measured_at,
        null::decimal(4, 2) as oxygen_mg_l,
        null::decimal(4, 2) as temperature_c,
        null::decimal(4, 2) as salinity_psu,
        null::decimal(5, 3) as nitrate_umol_l,
        null::varchar as delivery_id
)
where false
{% endif %}
