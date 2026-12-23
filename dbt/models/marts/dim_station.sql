select
    station_id,
    station_name,
    zone,
    depth_m,
    first_date,
    last_date
from {{ ref('stg_stations') }}
