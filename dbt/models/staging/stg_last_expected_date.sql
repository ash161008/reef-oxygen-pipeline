-- The last date we can expect data for. A day's file arrives the day after at the earliest, so later
-- dates are not missing yet. A folder dated after today says nothing about what should be here by now.
-- Today is the real UTC date, unless REEF_TODAY gives another.
select max(arrived_on) - 1 as last_expected_date
from {{ source('ingested', 'manifest') }}
where arrived_on <= '{{ env_var("REEF_TODAY", "") or run_started_at.strftime("%Y-%m-%d") }}'::date
