-- Every stored reading. Times become plain UTC timestamps, so results do not depend on the time
-- zone of the machine running the query.
select
    station_id,
    measured_at at time zone 'UTC' as measured_at_utc,
    oxygen_mg_l,
    temperature_c,
    salinity_psu,
    nitrate_umol_l,
    delivery_id
from {{ source('ingested', 'readings') }}
