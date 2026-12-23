"""Compare the finished tables with the generator's answer key.

The pipeline itself never reads the truth folder. This only reports what it finds: it does not
change the event rule, and a missed event is not an error.
"""

import argparse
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
    from read_csv($accepted, all_varchar = true)
    where (station_id, measured_at[:10]) not in (
        select (station_id, measurement_date) from read_csv($faults, all_varchar = true) where fault = 'withdrawal'
    )
    qualify revision = max(revision) over (partition by station_id, measured_at[:10])
"""

# A planted event and a detected one belong together if they share at least one hour at one station.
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
            select string_agg(distinct fault, ', ' order by fault) from oxygen_faults
            where oxygen_faults.station_id = planted.station_id
                and day between planted_start::date and (planted_end + interval 1 hour)::date
        ) as faults
    from planted
    full join detected
        on detected.station_id = planted.station_id
        and started_at_utc < planted_end
        and seen_until > planted_start
    order by coalesce(planted.station_id, detected.station_id), coalesce(planted_start, started_at_utc), started_at_utc
"""


@dataclass
class PlantedEvent:
    station_id: str
    start: datetime
    end: datetime  # the first normal hour
    ongoing: bool  # the data finished before the event did
    hours_without_oxygen: int
    faults: str
    detected: list[tuple]  # (start, end, status) of each detected event that overlaps it

    @property
    def result(self) -> str:
        return ("missed", "matched", "split")[min(len(self.detected), 2)]

    @property
    def is_exact(self) -> bool:
        expected = (self.start, None, "active") if self.ongoing else (self.start, self.end, "ended")
        return self.detected == [expected]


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
    for station, start, end, ongoing, event_id, seen_start, seen_end, status, no_oxygen, faults in rows:
        if station is None:
            extra.append(event_id)
            continue
        event = planted.setdefault(
            (station, start), PlantedEvent(station, start, end, ongoing, no_oxygen, faults or "", [])
        )
        if event_id:
            event.detected.append((seen_start, seen_end, status))
    return list(planted.values()), extra


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare the finished tables with the answer key.")
    parser.add_argument("--data", type=Path, default=Path("data"))
    options = parser.parse_args()

    with connect(options.data) as warehouse:
        rows, missing, unexpected = compare_hourly(warehouse, options.data)
        planted, extra = compare_events(warehouse, options.data)

    print(f"Hourly readings: {rows:,} rows, {missing} missing, {unexpected} unexpected")
    results = Counter(event.result for event in planted)
    print(f"Planted events: {len(planted)}")
    print(f"  matched {results['matched']}, of which {sum(e.is_exact for e in planted)} have the exact start and end")
    print(f"  missed  {results['missed']}")
    print(f"  split   {results['split']}")
    print(f"Extra detected events: {len(extra)} {' '.join(extra)}")
    print("This is an easy test: planted events stay well below 4 mg/L and normal readings well above it.")

    different = [event for event in planted if not event.is_exact]
    if different:
        print("\nEvents that differ from what was planted (end is the first normal hour):")
    for event in different:
        found = "; ".join(
            f"{start:%m-%d %H} to {f'{end:%m-%d %H}' if end else '?'} ({status})"
            for start, end, status in event.detected
        )
        print(
            f"  {event.result:7} {event.station_id} {event.start:%m-%d %H} to {event.end:%m-%d %H}"
            f" | found: {found or 'nothing'}"
            f" | {event.hours_without_oxygen} of {(event.end - event.start).total_seconds() / 3600:.0f} hours"
            f" without oxygen | {event.faults or 'no oxygen fault'}"
        )


if __name__ == "__main__":
    main()
