-- The last date we can expect data for. A day's file arrives the day after at the earliest, so later
-- dates are not missing yet. It is null if nothing has arrived, and then no date is expected.
--
-- Ingestion skips folders dated after today (UTC). The check here keeps a file loaded while the
-- computer's clock was wrong from making later dates expected.
select max(arrived_on) - 1 as last_expected_date
from {{ source('ingested', 'manifest') }}
where arrived_on <= '{{ run_started_at.strftime("%Y-%m-%d") }}'::date
