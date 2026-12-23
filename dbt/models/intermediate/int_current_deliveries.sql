-- The delivery that counts for each station and day: the highest accepted revision.
-- This must come from the manifest. A withdrawal has no readings, so choosing from the readings
-- would skip it and bring the withdrawn day back.
select *
from {{ ref('stg_deliveries') }}
qualify row_number() over (
    partition by station_id, measurement_date
    order by revision desc
) = 1
