-- One row per low-oxygen event at one station. docs/data-model.md explains the rule in words.
--
-- Two things always clear the slate: enough high hours in a row, or enough missing hours in a row.
-- Cutting each station's timeline at those points gives stretches that hold at most one event each.

{% set low_hours_to_confirm = var('low_hours_to_confirm') %}
{% set high_hours_to_end = var('high_hours_to_end') %}
{% set missing_hours_to_lose = var('missing_hours_to_lose') %}

-- Every expected hour, including those with no reading. A failed oxygen sensor counts as missing.
with hours as (
    select
        days.station_id,
        days.measurement_date + to_hours(clock.hour) as hour_utc,
        hourly.oxygen_mg_l,
        case
            when hourly.oxygen_mg_l is null then 'missing'
            when hourly.is_low_oxygen then 'low'
            else 'high'
        end as state
    from {{ ref('int_station_days') }} as days
    cross join (select unnest(range(24)) as hour) as clock
    left join {{ ref('fct_environment_hourly') }} as hourly
        on hourly.station_id = days.station_id
        and hourly.measured_at_utc = days.measurement_date + to_hours(clock.hour)
),

breaks as (
    select
        *,
        count(*) filter (where state = 'high') over (
            partition by station_id order by hour_utc
            rows between {{ high_hours_to_end - 1 }} preceding and current row
        ) = {{ high_hours_to_end }} as is_recovered,
        count(*) filter (where state = 'missing') over (
            partition by station_id order by hour_utc
            rows between {{ missing_hours_to_lose - 1 }} preceding and current row
        ) = {{ missing_hours_to_lose }} as is_lost
    from hours
),

-- The hour that causes a break is the last hour of its stretch.
stretches as (
    select
        *,
        count(*) filter (where is_recovered or is_lost) over (
            partition by station_id order by hour_utc
            rows between unbounded preceding and 1 preceding
        ) as stretch
    from breaks
),

-- Before an event is confirmed, even one high hour restarts the count of low hours.
runs as (
    select
        *,
        count(*) filter (where state = 'high') over (
            partition by station_id, stretch order by hour_utc
        ) as run
    from stretches
),

numbered as (
    select
        *,
        count(*) filter (where state = 'low') over (
            partition by station_id, stretch, run order by hour_utc
        ) as low_number,
        min(hour_utc) filter (where state = 'low') over (
            partition by station_id, stretch, run
        ) as run_started_at_utc
    from runs
),

confirmed as (
    select
        station_id,
        stretch,
        min(hour_utc) as start_confirmed_at_utc,
        arg_min(run_started_at_utc, hour_utc) as started_at_utc
    from numbered
    where state = 'low' and low_number = {{ low_hours_to_confirm }}
    group by station_id, stretch
),

closed as (
    select
        confirmed.*,
        case
            when bool_or(numbered.is_recovered) then 'ended'
            when bool_or(numbered.is_lost) then 'end_unknown'
            else 'active'
        end as status,
        max(numbered.hour_utc) filter (where numbered.is_recovered) as end_confirmed_at_utc
    from confirmed
    inner join numbered using (station_id, stretch)
    group by all
),

bounded as (
    select
        *,
        -- The event ended at the first of the high hours that confirmed it.
        end_confirmed_at_utc - to_hours({{ high_hours_to_end - 1 }}) as ended_at_utc
    from closed
),

event_hours as (
    select
        bounded.*,
        numbered.hour_utc,
        numbered.state,
        numbered.oxygen_mg_l,
        max(numbered.hour_utc) filter (where numbered.state != 'missing') over (
            partition by bounded.station_id, bounded.stretch
        ) as last_reading_at_utc
    from bounded
    inner join numbered
        on numbered.station_id = bounded.station_id
        and numbered.stretch = bounded.stretch
        and numbered.hour_utc >= bounded.started_at_utc
        and (bounded.ended_at_utc is null or numbered.hour_utc < bounded.ended_at_utc)
)

select
    station_id || '-' || strftime(started_at_utc, '%Y%m%dT%H') as event_id,
    station_id,
    started_at_utc::date as start_date,
    status,
    started_at_utc,
    start_confirmed_at_utc,
    ended_at_utc,
    end_confirmed_at_utc,
    last_reading_at_utc,
    (count(*) filter (where state = 'low'))::integer as low_hours,
    -- Without a known end, missing hours after the last reading are not part of the event.
    (count(*) filter (
        where state = 'missing' and hour_utc < coalesce(ended_at_utc, last_reading_at_utc)
    ))::integer as missing_hours,
    min(oxygen_mg_l) as min_oxygen_mg_l
from event_hours
group by all
