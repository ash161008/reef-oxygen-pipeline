select
    station_id,
    station_name,
    zone,
    depth_m::integer as depth_m,
    first_date::date as first_date,
    last_date::date as last_date
from {{ source('reference', 'stations') }}
