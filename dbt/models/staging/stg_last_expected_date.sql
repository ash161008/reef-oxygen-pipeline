-- The last date we can expect data for. A day's file arrives the day after at the earliest, so later
-- dates are not missing yet.
select max(arrived_on) - 1 as last_expected_date
from {{ source('ingested', 'manifest') }}
