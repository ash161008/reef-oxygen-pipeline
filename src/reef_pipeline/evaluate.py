"""Compare the finished tables with the generator's answer key.

The pipeline itself never reads the truth folder. This only reports what it finds: it does not
change the event rule, and a missed event is not an error. Hourly readings that do not match are.
The planted events assume a threshold of 4.00 mg/L, so it says little about tables built with another.
"""

import argparse
import sys
from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import duckdb

HOURLY_COLUMNS = """station_id, measured_at_utc, oxygen_mg_l, temperature_c, salinity_psu, nitrate_umol_l,
    revision, delivery_id"""

# What the hourly table should hold, worked out from the answer key alone: the highest revision of
# each day, without the days that were withdrawn.
EXPECTED_HOURLY = """
    select station_id, measured_at::timestamptz at time zone 'UTC' as measured_at_utc,
        oxygen_mg_l::decimal(4, 2), temperature_c::decimal(4, 2), salinity_psu::decimal(4, 2),
        nitrate_umol_l::decimal(5, 3), revision::integer as revision, delivery_id
    from read_csv($accepted, all_varchar = true) as accepted
    where (station_id, measured_at[:10]) not in (
        select (station_id, measurement_date) from read_csv($faults, all_varchar = true) where fault = 'withdrawal'
    )
    qualify accepted.revision::integer
        = max(accepted.revision::integer) over (partition by station_id, measured_at[:10])
"""

# A planted event and a detected one belong together if they share at least one hour at one station. A
# detected event that covers several planted ones counts only for the one it shares most hours with.
EVENT_PAIRS = """
    with planted as (
        select station_id, start_utc::timestamptz at time zone 'UTC' as planted_start,
            planted_start + to_hours(hours::integer) as planted_end,
            first_normal_hour_utc is null as ongoing
        from read_csv($planted, all_varchar = true)
        where kind = 'event'
    ),

    detected as (
        select *, coalesce(ended_at_utc, last_reading_at_utc + interval 1 hour) as seen_until
        from fct_oxygen_events
    ),

    assigned as (
        select detected.*, planted_start as assigned_to
        from detected
        left join planted
            on planted.station_id = detected.station_id
            and started_at_utc < planted_end
            and seen_until > planted_start
        qualify row_number() over (
            partition by event_id
            order by least(seen_until, planted_end) - greatest(started_at_utc, planted_start) desc nulls last,
                planted_start
        ) = 1
    ),

    oxygen_faults as (
        select station_id, measurement_date::date as day, fault
        from read_csv($faults, all_varchar = true)
        where fault in ('missing_file', 'missing_hours', 'withdrawal')
            or (fault = 'failed_sensor' and detail like 'oxygen%')
    )

    select planted.station_id, planted_start, planted_end, ongoing, event_id, started_at_utc, ended_at_utc, status,
        date_diff('hour', planted_start, planted_end) - (
            select count(oxygen_mg_l) from fct_environment_hourly as hourly
            where hourly.station_id = planted.station_id
                and measured_at_utc >= planted_start and measured_at_utc < planted_end
        ) as hours_without_oxygen,
        (
            select count(*) from fct_environment_hourly as hourly
            where hourly.station_id = planted.station_id
                and measured_at_utc >= planted_start and measured_at_utc < planted_end
                and not is_low_oxygen
        ) as hours_read_high,
        (
            select string_agg(distinct fault, ', ' order by fault) from oxygen_faults
            where oxygen_faults.station_id = planted.station_id
                and day between planted_start::date and (planted_end + interval 1 hour)::date
        ) as faults
    from planted
    full join assigned
        on assigned.station_id = planted.station_id
        and assigned.assigned_to = planted.planted_start
    order by coalesce(planted.station_id, assigned.station_id), coalesce(planted_start, started_at_utc), started_at_utc
"""


# How long the short dip behind an extra event was, or null if nothing was planted there.
DIP_UNDER_EVENT = """
    select max(hours::integer)
    from fct_oxygen_events as event
    inner join read_csv($planted, all_varchar = true) as dip
        on dip.kind = 'short_dip'
        and dip.station_id = event.station_id
        and dip.start_utc::timestamptz at time zone 'UTC'
            < coalesce(ended_at_utc, last_reading_at_utc + interval 1 hour)
        and dip.start_utc::timestamptz at time zone 'UTC' + to_hours(dip.hours::integer) > started_at_utc
    where event_id = $event_id
"""


@dataclass
class PlantedEvent:
    station_id: str
    start: datetime
    end: datetime  # the first normal hour
    ongoing: bool  # the data finished before the event did
    hours_without_oxygen: int
    hours_read_high: int  # noise pushed these readings to 4 mg/L or above
    faults: str
    detected: list[tuple]  # (start, end, status) of each detected event that overlaps it

    @property
    def result(self) -> str:
        return ("missed", "matched", "split")[min(len(self.detected), 2)]

    @property
    def is_exact(self) -> bool:
        expected = (self.start, None, "active") if self.ongoing else (self.start, self.end, "ended")
        return self.detected == [expected]

    @property
    def cause(self) -> str:
        """What got in the way inside the event."""
        causes = {"readings lost": self.hours_without_oxygen, "noise": self.hours_read_high}
        return " and ".join(name for name, hours in causes.items() if hours) or "neither"


def _paths(data: Path, *names: str) -> dict[str, str]:
    files = {
        "accepted": "expected_accepted_readings.csv",
        "faults": "injected_faults.csv",
        "planted": "planted_events.csv",
    }
    return {name: str(Path(data) / "truth" / files[name]) for name in names}


def connect(data: Path) -> duckdb.DuckDBPyConnection:
    return duckdb.connect(str(Path(data) / "warehouse.duckdb"), read_only=True)


def compare_hourly(warehouse: duckdb.DuckDBPyConnection, data: Path) -> tuple[int, int, int]:
    """Return (rows in the hourly table, rows missing from it, rows that should not be there)."""
    files = _paths(data, "accepted", "faults")
    actual = f"select {HOURLY_COLUMNS} from fct_environment_hourly"

    def count(query: str, parameters: dict | None = None) -> int:
        return warehouse.execute(f"select count(*) from ({query})", parameters).fetchone()[0]

    return (
        count(actual),
        count(f"({EXPECTED_HOURLY}) except all ({actual})", files),
        count(f"({actual}) except all ({EXPECTED_HOURLY})", files),
    )


def compare_events(warehouse: duckdb.DuckDBPyConnection, data: Path) -> tuple[list[PlantedEvent], list[str]]:
    """Return every planted event with what was detected, and the IDs of extra detected events."""
    planted: dict[tuple, PlantedEvent] = {}
    extra = []
    rows = warehouse.execute(EVENT_PAIRS, _paths(data, "planted", "faults")).fetchall()
    for station, start, end, ongoing, event_id, seen_start, seen_end, status, no_oxygen, read_high, faults in rows:
        if station is None:
            extra.append(event_id)
            continue
        event = planted.setdefault(
            (station, start), PlantedEvent(station, start, end, ongoing, no_oxygen, read_high, faults or "", [])
        )
        if event_id:
            event.detected.append((seen_start, seen_end, status))
    return list(planted.values()), extra


def dip_under(warehouse: duckdb.DuckDBPyConnection, data: Path, event_id: str) -> int | None:
    return warehouse.execute(DIP_UNDER_EVENT, _paths(data, "planted") | {"event_id": event_id}).fetchone()[0]


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare the finished tables with the answer key.")
    parser.add_argument("--data", type=Path, default=Path("data"))
    parser.add_argument("--show", type=int, default=20, help="how many differing events to list")
    options = parser.parse_args()

    with connect(options.data) as warehouse:
        rows, missing, unexpected = compare_hourly(warehouse, options.data)
        planted, extra = compare_events(warehouse, options.data)
        dips = Counter(dip_under(warehouse, options.data, event_id) for event_id in extra)
        near, readings = warehouse.execute(
            "select count(*) filter (where abs(oxygen_mg_l - 4) < 0.2), count(oxygen_mg_l) from fct_environment_hourly"
        ).fetchone()

    print(f"Hourly readings: {rows:,} rows, {missing} missing, {unexpected} unexpected")
    results = Counter(event.result for event in planted)
    print(f"Planted events: {len(planted)}")
    print(f"  matched {results['matched']}, of which {sum(e.is_exact for e in planted)} have the exact start and end")
    print(f"  missed  {results['missed']}")
    print(f"  split   {results['split']}")
    causes = Counter((event.result, event.cause) for event in planted if event.result != "matched")
    for (result, cause), count in sorted(causes.items()):
        print(f"    {result} with {cause} inside the event: {count}")
    print(f"False events: {len(extra)}")
    for hours, count in sorted(dips.items(), key=lambda item: (item[0] is None, item[0])):
        print(f"    {f'on a planted dip of {hours} hours' if hours else 'where nothing was planted'}: {count}")
    if near:
        print(f"Readings within 0.2 mg/L of the threshold: {near:,} of {readings:,} ({near / readings:.1%})")
    else:
        print("This is an easy test: no reading is within 0.2 mg/L of the threshold.")

    different = [event for event in planted if not event.is_exact]
    if different:
        print("\nEvents that differ from what was planted (end is the first normal hour):")
    for event in different[: options.show]:
        found = "; ".join(
            f"{start:%m-%d %H} to {f'{end:%m-%d %H}' if end else '?'} ({status})"
            for start, end, status in event.detected
        )
        print(
            f"  {event.result:7} {event.station_id} {event.start:%m-%d %H} to {event.end:%m-%d %H}"
            f" | found: {found or 'nothing'}"
            f" | {event.hours_without_oxygen} of {(event.end - event.start).total_seconds() / 3600:.0f} hours"
            f" without oxygen, {event.hours_read_high} read as high | {event.faults or 'no oxygen fault'}"
        )
    if len(different) > options.show:
        print(f"  ... and {len(different) - options.show} more. Use --show to list them.")
    if missing or unexpected:
        sys.exit("Error: the hourly readings do not match the answer key.")


if __name__ == "__main__":
    main()
