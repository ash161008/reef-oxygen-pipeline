-- Facts that must hold for any event, and events at one station must not overlap.
with events as (
    select
        *,
        lead(started_at_utc) over (partition by station_id order by started_at_utc) as next_started_at_utc
    from {{ ref('fct_oxygen_events') }}
)

select *
from events
where started_at_utc >= start_confirmed_at_utc
    or last_reading_at_utc < start_confirmed_at_utc
    or (status = 'ended') != (ended_at_utc is not null)
    or (ended_at_utc is null) != (end_confirmed_at_utc is null)
    or ended_at_utc <= start_confirmed_at_utc
    or low_hours < {{ var('low_hours_to_confirm') }}
    or min_oxygen_mg_l >= {{ var('low_oxygen_mg_l') }}
    or next_started_at_utc <= coalesce(end_confirmed_at_utc, last_reading_at_utc)
