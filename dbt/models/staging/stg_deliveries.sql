-- One row per accepted delivery. A rejected file can share its delivery ID with the fixed version,
-- so everything downstream must start from accepted rows only.
select
    station_id,
    measurement_date,
    revision,
    delivery_id,
    rows_stored
from {{ source('ingested', 'manifest') }}
where status = 'accepted'
