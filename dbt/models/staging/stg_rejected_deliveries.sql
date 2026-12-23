-- Rejected files whose station and date could be read. The rest cannot be tied to any day.
select
    station_id,
    measurement_date,
    reason
from {{ source('ingested', 'manifest') }}
where status = 'rejected'
    and station_id is not null
    and measurement_date is not null
