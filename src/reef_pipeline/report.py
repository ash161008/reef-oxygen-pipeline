"""Say what changed since the last report. Run it after a successful dbt build.

The tables are compared with a snapshot saved by the last report, not with how they looked when this
run began. If a run stops halfway, the next report covers its work too.
"""

import argparse
import json
import os
from collections import Counter
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import duckdb

from .evaluate import connect
from .store import Store

SNAPSHOT = "last_report.json"
DAYS = "select station_id, measurement_date::text, day_status, delivery_id from fct_environment_daily"
EVENTS = """
    select event_id, status, started_at_utc::text, ended_at_utc::text, low_hours, missing_hours, min_oxygen_mg_l::text,
        start_confirmed_at_utc::text, end_confirmed_at_utc::text, last_reading_at_utc::text
    from fct_oxygen_events
"""
# Stations with no file at all for their latest expected days, and for how many days in a row.
QUIET = """
    with last_file as (
        select station_id, max(measurement_date) as latest_day,
            max(measurement_date) filter (where day_status != 'never_sent') as last_day_with_file,
            min(measurement_date) as first_day
        from fct_environment_daily
        group by station_id
    )

    select station_id, latest_day - coalesce(last_day_with_file, first_day - 1) as silent_days
    from last_file
    where silent_days > 0
    order by station_id
"""


@dataclass
class Changes:
    before: int
    now: int
    added: list[str] = field(default_factory=list)
    changed: list[str] = field(default_factory=list)
    removed: list[str] = field(default_factory=list)

    def check(self, name: str) -> None:
        if self.before + len(self.added) - len(self.removed) != self.now:
            raise RuntimeError(f"the {name} do not add up: {self}")


@dataclass
class Report:
    files_before: int
    files_now: int
    files: Counter  # new files by status
    rejected: list[str]
    not_used: int  # accepted, but not the newest revision of its day
    waiting: int  # accepted, but its day is not expected yet
    days: Changes
    events: Changes
    quiet: list[tuple[str, int]]
    warning: str | None = None

    def __str__(self) -> str:
        new = sum(self.files.values())
        lines = [
            *([f"Warning: {self.warning}"] if self.warning else []),
            f"Files:  {new} new = {self.files['accepted']} accepted + {self.files['duplicate']} duplicate"
            f" + {self.files['rejected']} rejected ({self.files_before} before, {self.files_now} now)",
            *_shorten(self.rejected),
            *([f"          {self.not_used} accepted but not used: a newer revision counts"] if self.not_used else []),
            *([f"          {self.waiting} accepted but waiting: the day is not expected yet"] if self.waiting else []),
            _summary("Days:  ", self.days),
            *_shorten(self.days.changed + self.days.removed),
            _summary("Events:", self.events),
            *_shorten(self.events.added + self.events.changed + self.events.removed),
            "Quiet:  " + (", ".join(f"{station} (no file for {days} day{'s' * (days > 1)})"
                                    for station, days in self.quiet) or "no stations"),
        ]
        return "\n".join(lines)


def report(data: Path, today: date | None = None) -> Report:
    """Compare the tables with the last report, check that the counts add up, and save a new snapshot.

    If `today` is given, also warn when no station has sent a file that day.
    """
    data = Path(data)
    snapshot = data / SNAPSHOT
    last = json.loads(snapshot.read_text()) if snapshot.exists() else {"batch": 0, "files": 0, "days": [], "events": []}
    store = Store(data / "ingested")
    manifest = store.read_manifest().to_pylist()
    batch = max(store.committed_batches(), default=0)
    with connect(data) as warehouse:
        built = _last_complete_build(warehouse)
        if built is None:
            raise RuntimeError("the last dbt build failed, stopped early or left something out. Run dbt build first.")
        if built != batch:
            raise RuntimeError(f"the tables include batches up to {built}, but {batch} is ingested. "
                               "Run dbt build first.")
        days = warehouse.execute(DAYS).fetchall()
        events = warehouse.execute(EVENTS).fetchall()
        quiet = warehouse.execute(QUIET).fetchall()
        stations = {station for (station,) in warehouse.execute("select station_id from dim_station").fetchall()}
    current = _current_deliveries(manifest)

    expected = {(station, day) for station, day, *_ in days}
    new_files = [row for row in manifest if row["batch_id"] > last["batch"]]
    result = Report(
        files_before=last["files"],
        files_now=len(manifest),
        files=Counter(row["status"] for row in new_files),
        rejected=[f"rejected {row['path']}: {row['reason']}" for row in new_files if row["status"] == "rejected"],
        not_used=sum(row["status"] == "accepted" and current[_key(row)] is not row for row in new_files),
        waiting=sum(row["status"] == "accepted" and current[_key(row)] is row and _key(row) not in expected
                    for row in new_files),
        days=_compare({(s, d): tuple(rest) for s, d, *rest in last["days"]},
                      {(s, d): tuple(rest) for s, d, *rest in days}, _describe_day),
        events=_compare({key: tuple(rest) for key, *rest in last["events"]},
                        {key: tuple(rest) for key, *rest in events}, _describe_event),
        quiet=quiet,
        warning=_silence(manifest, stations, today) if today else None,
    )
    if result.files_before + sum(result.files.values()) != result.files_now:
        raise RuntimeError(f"the files do not add up: {result.files_before} before, {dict(result.files)} new, "
                           f"{result.files_now} now. If data was deleted, delete {snapshot} as well.")
    result.days.check("days")
    result.events.check("events")

    temporary = snapshot.with_suffix(".tmp")
    temporary.write_text(json.dumps({"batch": batch, "files": len(manifest), "days": days, "events": events}))
    os.replace(temporary, snapshot)
    return result


def _last_complete_build(warehouse: duckdb.DuckDBPyConnection) -> int | None:
    try:
        return warehouse.execute("select last_batch from build_status").fetchone()[0]
    except duckdb.CatalogException:  # nothing was ever built
        return None


def _silence(manifest: list[dict], stations: set[str], today: date) -> str | None:
    """A warning if no station on the list sent anything today. Even a rejected file is a sign of life."""
    arrivals = [row["arrived_on"] for row in manifest if row["station_id"] in stations and row["arrived_on"] <= today]
    if today in arrivals:
        return None
    return f"no station has sent anything on {today}. Last file: {max(arrivals, default='never')}"


def _key(row: dict) -> tuple[str, str]:
    return row["station_id"], str(row["measurement_date"])


def _current_deliveries(manifest: list[dict]) -> dict[tuple[str, str], dict]:
    """The accepted file with the highest revision, for each station and day."""
    accepted = (row for row in manifest if row["status"] == "accepted")
    return {_key(row): row for row in sorted(accepted, key=lambda row: row["revision"])}


def _compare(before: dict, now: dict, describe) -> Changes:
    return Changes(
        before=len(before),
        now=len(now),
        added=[describe("added", key, None, now[key]) for key in sorted(now.keys() - before.keys())],
        changed=[describe("changed", key, before[key], now[key])
                 # A snapshot from an older version can have fewer columns. New ones are added at the end.
                 for key in sorted(now.keys() & before.keys()) if before[key] != now[key][: len(before[key])]],
        removed=[describe("removed", key, before[key], None) for key in sorted(before.keys() - now.keys())],
    )


def _describe_day(change: str, key: tuple[str, str], before: tuple | None, now: tuple | None) -> str:
    if change != "changed":
        return f"{change} {' '.join(key)}: {(now or before)[0]}"
    status = before[0] if before[0] == now[0] else f"{before[0]} -> {now[0]}"
    return f"changed {' '.join(key)}: {status}, delivery {before[1] or 'none'} -> {now[1] or 'none'}"


def _describe_event(change: str, key: str, before: tuple | None, now: tuple | None) -> str:
    status, _, ended, low_hours, *_ = now or before
    if change == "changed" and before[0] != status:
        status = f"{before[0]} -> {status}"
    until = f", ended {ended[:16]}" if ended else ""
    confirmed = ""
    if change == "changed":
        for name, old, new in zip(("start", "end"), before[6:8], now[6:8], strict=False):
            if old and new and old != new:
                confirmed += f", {name} confirmed {old[:16]} -> {new[:16]}"
    return f"{change} {key}: {status}, {low_hours} low hours{until}{confirmed}"


def _summary(name: str, changes: Changes) -> str:
    return (f"{name} {len(changes.added)} added, {len(changes.changed)} changed, {len(changes.removed)} removed"
            f" ({changes.before} before, {changes.now} now)")


def _shorten(lines: list[str], most: int = 10) -> list[str]:
    shown = [f"          {line}" for line in lines[:most]]
    return shown + [f"          ... and {len(lines) - most} more"] if len(lines) > most else shown


def main() -> None:
    parser = argparse.ArgumentParser(description="Say what changed since the last report.")
    parser.add_argument("--data", type=Path, default=Path("data"))
    parser.add_argument("--today", type=date.fromisoformat, help="warn if no station has sent anything on this date")
    options = parser.parse_args()
    print(report(options.data, options.today))


if __name__ == "__main__":
    main()
