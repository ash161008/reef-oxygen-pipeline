"""Incremental runs must give exactly what a full rebuild gives, and touch nothing else."""

import random
import shutil
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path

import pytest
from helpers import GOOD, delivery_text, land
from warehouse import DBT_PROJECT, Warehouse, build

from reef_pipeline.generate import SIZES, generate
from reef_pipeline.ingest import ingest
from reef_pipeline.store import Store

TABLES = {
    "dim_station": "station_id",
    "dim_date": "date_day",
    "fct_environment_hourly": "station_id, measured_at_utc",
    "fct_environment_daily": "station_id, measurement_date",
    "fct_oxygen_events": "event_id",
}
HAS_UPDATE_TIME = ("fct_environment_hourly", "fct_environment_daily")
LOW = ("3.00", *GOOD[1:])


def contents(warehouse: Warehouse, with_update_time: bool = False) -> dict[str, list[tuple]]:
    """Every row of every table. The update time is the one thing a full rebuild may change."""
    result = {}
    for table, order in TABLES.items():
        hide = "exclude (updated_at_utc)" if table in HAS_UPDATE_TIME and not with_update_time else ""
        result[table] = warehouse.query(f"select * {hide} from {table} order by {order}")
    return result


def full_rebuild(data: Path) -> Warehouse:
    """A new warehouse built in one go from the same ingested files."""
    copy = data.with_name(f"{data.name}-rebuilt-{len(list(data.parent.glob(f'{data.name}-rebuilt-*')))}")
    for folder in ("ingested", "reference"):
        shutil.copytree(data / folder, copy / folder)
    return build(copy)


def add_files(source: Path, data: Path, names: list[str]) -> None:
    """Land some of the generated files, and ingest them."""
    for name in names:
        target = data / "landing" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(source / "landing" / name, target)
    ingest(data / "landing", Store(data / "ingested"))


@dataclass
class Outcome:
    """What was in the tables at each point of a scenario."""

    steps: dict[str, dict] = field(default_factory=dict)
    all_passed: bool = True

    def record(self, name: str, warehouse: Warehouse, with_update_time: bool = False) -> None:
        self.all_passed &= warehouse.succeeded
        self.steps[name] = contents(warehouse, with_update_time)


def new_folder(root: Path, name: str) -> Path:
    shutil.copytree(root / "source/reference", root / name / "reference")
    return root / name


def arrive_in_order(root: Path, name: str, files: list[str]) -> Outcome:
    data, outcome = new_folder(root, name), Outcome()
    third = len(files) // 3 + 1
    for step in range(3):
        add_files(root / "source", data, files[step * third : (step + 1) * third])
        outcome.record(f"incremental {step}", build(data))
        if step == 2 or name == "shuffled":
            outcome.record(f"rebuilt {step}", full_rebuild(data))
    return outcome


def split_before_replacements(files: list[str]) -> tuple[list[str], list[str]]:
    """Hold back the last files, which include a correction, and the withdrawal. What they replace loads first."""
    held_back = [name for name in files if name.endswith("/D000018.csv")] + files[-5:]
    return [name for name in files if name not in held_back], held_back


def stop_between_tables(root: Path, files: list[str]) -> Outcome:
    """The hourly table is updated, and then the run stops before the daily one."""
    data, outcome = new_folder(root, "stop-between"), Outcome()
    first, held_back = split_before_replacements(files)
    add_files(root / "source", data, first)
    build(data)
    add_files(root / "source", data, held_back)
    outcome.record("stopped", build(data, DBT_PROJECT, "--select", "+fct_environment_hourly",
                                    "--indirect-selection", "cautious"))
    outcome.record("incremental", build(data))
    outcome.record("rebuilt", full_rebuild(data))
    return outcome


def stop_inside_a_table(root: Path, files: list[str]) -> Outcome:
    """The run fails after replaced readings are deleted, and before new ones are added."""
    data, outcome = new_folder(root, "stop-inside"), Outcome()
    first, held_back = split_before_replacements(files)
    add_files(root / "source", data, first)
    outcome.record("before", build(data), with_update_time=True)
    add_files(root / "source", data, held_back)

    project = root / "failing-project"
    shutil.copytree(DBT_PROJECT, project, ignore=shutil.ignore_patterns("target", "logs"))
    with open(project / "models/marts/fct_environment_hourly.sql", "a") as model:
        model.write("and error('stopped halfway') is null\n")
    failed = build(data, project)
    assert not failed.succeeded
    assert "stopped halfway" in failed.log
    outcome.steps["failed"] = contents(failed, with_update_time=True)

    outcome.record("incremental", build(data))
    outcome.record("rebuilt", full_rebuild(data))
    return outcome


def change_one_station(root: Path, files: list[str]) -> Outcome:
    """One change at a time after everything has loaded. Day 2025-01-05 of ST-02 has no fault."""
    data, outcome = new_folder(root, "one-station"), Outcome()
    add_files(root / "source", data, files)
    outcome.record("start", build(data), with_update_time=True)

    def send(name: str, text: str) -> None:
        land(data / "landing", "2025-03-01", name, text)
        ingest(data / "landing", Store(data / "ingested"))
        outcome.record(name, build(data), with_update_time=True)

    station, never_sent_day = never_sent(outcome.steps["start"])
    day = {"station": "ST-02", "day": "2025-01-05"}
    send("correction", delivery_text(**day, revision=8, delivery_id="correction", values=LOW))
    send("older", delivery_text(**day, revision=7, delivery_id="older"))
    send("withdrawal", delivery_text(**day, revision=9, delivery_id="withdrawal", hours=[]))
    send("rejected", delivery_text(station=station, day=str(never_sent_day), delivery_id="rejected", hours=[1, 1]))
    outcome.record("nothing new", build(data), with_update_time=True)
    outcome.record("rebuilt", full_rebuild(data))
    outcome.record("refreshed", build(data, DBT_PROJECT, "--full-refresh"))
    return outcome


def never_sent(tables: dict) -> tuple:
    return next(row[:2] for row in tables["fct_environment_daily"] if row[2] == "never_sent")


@pytest.fixture(scope="module")
def outcomes(tmp_path_factory) -> dict[str, Outcome]:
    root = tmp_path_factory.mktemp("incremental")
    generate(SIZES["small"], root / "source")
    landing = root / "source/landing"
    files = sorted(path.relative_to(landing).as_posix() for path in landing.rglob("*.csv"))
    shuffled = random.Random(1).sample(files, len(files))
    with ThreadPoolExecutor(max_workers=6) as pool:
        runs = {
            "one station": pool.submit(change_one_station, root, files),
            "in order": pool.submit(arrive_in_order, root, "in-order", files),
            "reversed": pool.submit(arrive_in_order, root, "reversed", files[::-1]),
            "shuffled": pool.submit(arrive_in_order, root, "shuffled", shuffled),
            "stop between": pool.submit(stop_between_tables, root, files),
            "stop inside": pool.submit(stop_inside_a_table, root, files),
        }
    return {name: run.result() for name, run in runs.items()}


@pytest.mark.parametrize("order", ["in order", "reversed", "shuffled"])
def test_any_arrival_order_equals_a_full_rebuild(outcomes, order):
    outcome = outcomes[order]
    assert outcome.all_passed
    assert outcome.steps["incremental 0"] != outcome.steps["incremental 1"] != outcome.steps["incremental 2"]
    compared = [step for step in range(3) if f"rebuilt {step}" in outcome.steps]
    assert compared == ([0, 1, 2] if order == "shuffled" else [2])
    for step in compared:
        assert outcome.steps[f"incremental {step}"] == outcome.steps[f"rebuilt {step}"]


def test_run_that_stops_between_tables_is_repaired(outcomes):
    outcome = outcomes["stop between"]
    assert outcome.all_passed
    stopped, rebuilt = outcome.steps["stopped"], outcome.steps["rebuilt"]
    assert stopped["fct_environment_hourly"] == rebuilt["fct_environment_hourly"]
    assert stopped["fct_environment_daily"] != rebuilt["fct_environment_daily"]
    assert outcome.steps["incremental"] == rebuilt


def test_run_that_stops_inside_a_table_is_undone_then_repaired(outcomes):
    outcome = outcomes["stop inside"]
    assert outcome.all_passed
    before, rebuilt = outcome.steps["before"], outcome.steps["rebuilt"]
    assert outcome.steps["failed"] == before
    # The run did have readings to delete, so their survival means the delete was undone.
    held_before = {row[-2] for row in before["fct_environment_hourly"]}
    held_after = {row[-1] for row in rebuilt["fct_environment_hourly"]}
    assert held_before - held_after == {"D000017", "D000059"}  # one withdrawn, one corrected
    assert outcome.steps["incremental"] == rebuilt


def changed_days(before: dict, after: dict, table: str) -> set[tuple]:
    """Station and date of every row that is not exactly the same, including its update time."""
    date_column = {"fct_environment_hourly": 2, "fct_environment_daily": 1}[table]
    return {(row[0], str(row[date_column])) for row in set(before[table]) ^ set(after[table])}


def stations_with_changed_events(before: dict, after: dict) -> set[str]:
    return {row[1] for row in set(before["fct_oxygen_events"]) ^ set(after["fct_oxygen_events"])}


def test_only_the_affected_day_changes(outcomes):
    outcome = outcomes["one station"]
    assert outcome.all_passed
    steps = outcome.steps
    changed_day = {("ST-02", "2025-01-05")}

    for table in HAS_UPDATE_TIME:
        assert changed_days(steps["start"], steps["correction"], table) == changed_day
        assert changed_days(steps["correction"], steps["older"], table) == set()
        assert changed_days(steps["older"], steps["withdrawal"], table) == changed_day
        assert changed_days(steps["rejected"], steps["nothing new"], table) == set()
    # An event can start the evening before, so events are compared by station.
    assert stations_with_changed_events(steps["start"], steps["correction"]) == {"ST-02"}
    assert stations_with_changed_events(steps["correction"], steps["older"]) == set()
    assert stations_with_changed_events(steps["older"], steps["withdrawal"]) == {"ST-02"}
    assert stations_with_changed_events(steps["withdrawal"], steps["nothing new"]) == set()

    station, day = never_sent(steps["start"])
    assert changed_days(steps["withdrawal"], steps["rejected"], "fct_environment_daily") == {(station, str(day))}
    assert changed_days(steps["withdrawal"], steps["rejected"], "fct_environment_hourly") == set()

    status = {row[:2]: row[2] for row in steps["nothing new"]["fct_environment_daily"]}
    assert status[station, day] == "rejected_only"
    assert [value for (s, d), value in status.items() if (s, str(d)) in changed_day] == ["withdrawn"]


def test_changes_to_one_station_equal_a_full_rebuild(outcomes):
    steps = outcomes["one station"].steps
    without_time = {
        table: [row[:-1] for row in rows] if table in HAS_UPDATE_TIME else rows
        for table, rows in steps["nothing new"].items()
    }
    assert without_time == steps["rebuilt"] == steps["refreshed"]
