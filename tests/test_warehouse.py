"""Build the real dbt project on small datasets and check the tables."""

import csv
import json
import random
import re
import shutil
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from helpers import GOOD, delivery_text, land
from warehouse import DBT_PROJECT, Warehouse, build

from reef_pipeline.contract import READINGS_SCHEMA
from reef_pipeline.evaluate import compare_events, compare_hourly, connect, dip_under
from reef_pipeline.generate import SIZES, generate
from reef_pipeline.ingest import ingest
from reef_pipeline.store import Store

EXAMPLES = json.loads((Path(__file__).parent / "fixtures/event_examples.json").read_text())["examples"]

# The tempting mistake: take the highest revision found in the readings, not in the manifest.
REVISION_FROM_READINGS = """
select deliveries.*
from {{ ref('stg_deliveries') }} as deliveries
where delivery_id in (select delivery_id from {{ ref('stg_readings') }})
qualify row_number() over (partition by station_id, measurement_date order by revision desc) = 1
"""


def write_stations(data: Path, stations: dict[str, tuple[date, date]]) -> None:
    (data / "reference").mkdir(parents=True)
    with open(data / "reference/stations.csv", "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(("station_id", "station_name", "zone", "depth_m", "first_date", "last_date"))
        writer.writerows((s, f"Test {s}", "Lagoon", 5, first, last) for s, (first, last) in stations.items())


def project_with_the_revision_mistake(folder: Path) -> Path:
    shutil.copytree(DBT_PROJECT, folder, ignore=shutil.ignore_patterns("target", "logs"))
    (folder / "models/intermediate/int_current_deliveries.sql").write_text(REVISION_FROM_READINGS)
    return folder


def leave_uncommitted_readings(data: Path) -> None:
    """What a crash leaves behind, including a fixed file that reuses its rejected version's ID."""
    store = Store(data / "ingested")
    rejected = next(r for r in store.read_manifest().to_pylist() if r["status"] == "rejected")
    row = store.read_readings().slice(0, 1).to_pylist()[0]
    leftovers = [row | {"delivery_id": name, "revision": 9} for name in ("UNCOMMITTED", rejected["delivery_id"])]
    pq.write_table(
        pa.Table.from_pylist(leftovers, schema=READINGS_SCHEMA),
        store.readings / "month=2025-01/batch-000099.parquet",
    )


def value_for(state: str, rng: random.Random) -> tuple[str, ...] | None:
    """Oxygen that is low, high or missing, often right at the threshold. None means no row."""
    if state == "L":
        return (rng.choice(["3.99", f"{rng.uniform(1, 3.99):.2f}"]), *GOOD[1:])
    if state == "H":
        return (rng.choice(["4.00", f"{rng.uniform(4, 9):.2f}"]), *GOOD[1:])
    return rng.choice([None, ("", *GOOD[1:])])


def land_timeline(data: Path, station: str, values: list[tuple | None]) -> None:
    """Deliver one value per hour, starting at midnight on 1 January 2025."""
    for start in range(0, len(values), 24):
        day = date(2025, 1, 1) + timedelta(days=start // 24)
        rows = {hour: value for hour, value in enumerate(values[start : start + 24]) if value}
        delivery_id = f"{station}-{day}"
        land(data / "landing", str(day + timedelta(days=1)), delivery_id,
             delivery_text(day=str(day), delivery_id=delivery_id, values=rows, station=station))


BAD = ("ERR", *GOOD[1:])

# One day each: the files that arrive for it, as changes to a good file, and the expected status.
STATUS_CASES = [
    ("invalid value", [{"values": BAD}], "rejected_only"),
    ("two rejected files", [{"values": BAD}, {"revision": 2, "values": BAD}], "rejected_only"),
    ("cut off", [{"edit": lambda text: text[:-2]}], "rejected_only"),
    ("unreadable date", [{"edit": lambda text: re.sub("date: .*", "date: unknown", text)}], "never_sent"),
    ("unreadable station", [{"edit": lambda text: re.sub("station_id: .*", "station_id: ?", text)}], "never_sent"),
    ("no file", [], "never_sent"),
    ("rejected, then fixed", [{"values": BAD}, {}], "received"),
    ("bad correction", [{}, {"revision": 2, "values": BAD}], "received"),
    ("withdrawn, then a bad file", [{}, {"revision": 2, "hours": []}, {"revision": 3, "values": BAD}], "withdrawn"),
]


def land_status_cases(data: Path, station: str) -> None:
    for offset, (_, files, _) in enumerate(STATUS_CASES):
        day = str(date(2025, 1, 1) + timedelta(days=offset))
        for number, changes in enumerate(files):
            delivery_id = f"status-{offset}-{number}"
            options = {key: value for key, value in changes.items() if key != "edit"}
            text = delivery_text(day=day, delivery_id=delivery_id, station=station, **options)
            text = changes.get("edit", lambda text: text)(text)
            land(data / "landing", f"2025-02-{number + 1:02d}", delivery_id, text)


def random_timelines() -> dict[str, tuple[str, list[tuple | None]]]:
    """Stations with different mixes of low, high and missing hours, so every branch is reached."""
    rng = random.Random(1)
    timelines = {}
    for number in range(1, 61):
        weights = (rng.uniform(0.5, 0.9), rng.uniform(0.05, 0.3), rng.uniform(0.05, 0.4))
        states = "".join(rng.choices("LH-", weights, k=8 * 24))
        timelines[f"ST-{number:02d}"] = (states, [value_for(state, rng) for state in states])
    return timelines


@pytest.fixture(scope="module")
def warehouses(tmp_path_factory) -> dict[str, Warehouse]:
    """Each dbt run takes a few seconds to start, so all of them run side by side."""
    root = tmp_path_factory.mktemp("warehouses")

    generate(SIZES["small"], root / "small")
    ingest(root / "small/landing", Store(root / "small/ingested"))
    for name in ("mistake", "unlisted"):
        shutil.copytree(root / "small", root / name)
    leave_uncommitted_readings(root / "small")

    stations = root / "unlisted/reference/stations.csv"
    stations.write_text(re.sub("ST-04.*\n", "", stations.read_text()))

    # Each example ends at the last hour of its only day, after hours that are all high. Stations 1
    # to 8 leave missing hours out, and stations 21 to 28 send them with a failed oxygen sensor.
    day = date(2025, 1, 1)
    stations = {f"ST-{base + i:02d}": (day, day) for base in (1, 21) for i in range(8)}
    stations["ST-41"] = (day, day + timedelta(days=len(STATUS_CASES) - 1))
    write_stations(root / "examples", stations)
    land_status_cases(root / "examples", "ST-41")
    for base, missing in ((1, None), (21, ("", *GOOD[1:]))):
        values = {"L": ("3.99", *GOOD[1:]), "H": ("4.00", *GOOD[1:]), "-": missing}
        for i, example in enumerate(EXAMPLES):
            states = example["pattern"].rjust(24, "H")
            land_timeline(root / "examples", f"ST-{base + i:02d}", [values[state] for state in states])
    ingest(root / "examples/landing", Store(root / "examples/ingested"))

    timelines = random_timelines()
    write_stations(root / "random", {station: (day, day + timedelta(days=7)) for station in timelines})
    for station, (_, values) in timelines.items():
        land_timeline(root / "random", station, values)
    ingest(root / "random/landing", Store(root / "random/ingested"))

    projects = {name: DBT_PROJECT for name in ("small", "unlisted", "examples", "random")}
    projects["mistake"] = project_with_the_revision_mistake(root / "mistaken-project")
    with ThreadPoolExecutor() as pool:
        runs = {name: pool.submit(build, root / name, project) for name, project in projects.items()}
    return {name: run.result() for name, run in runs.items()}


@pytest.mark.parametrize("name", ["small", "examples", "random"])
def test_dbt_build_passes(warehouses, name):
    assert warehouses[name].succeeded, warehouses[name].log


def test_hourly_table_matches_the_answer_key(warehouses):
    data = warehouses["small"].data
    with connect(data) as connection:
        rows, missing, unexpected = compare_hourly(connection, data)
    assert rows > 1000
    assert (missing, unexpected) == (0, 0)


def test_uncommitted_readings_never_appear(warehouses):
    small = warehouses["small"]
    leftovers = duckdb.sql(
        f"select distinct delivery_id from read_parquet('{small.data}/ingested/readings/*/batch-000099.parquet')"
    ).fetchall()
    assert len(leftovers) == 2
    found = small.query("select distinct delivery_id from fct_environment_hourly")
    assert not set(leftovers) & set(found)


def test_choosing_the_revision_from_readings_is_caught(warehouses):
    mistake = warehouses["mistake"]
    assert not mistake.succeeded
    assert mistake.failed_tests == {"assert_no_replaced_readings"}
    with connect(mistake.data) as connection:
        assert compare_hourly(connection, mistake.data)[1:] == (0, 24)  # one withdrawn day came back


def test_station_removed_from_the_list_after_loading_fails(warehouses):
    """Ingestion rejects unlisted stations, so this needs the list to change afterwards."""
    unlisted = warehouses["unlisted"]
    assert not unlisted.succeeded
    assert "reading_station_is_on_station_list" in unlisted.failed_tests


def test_daily_table(warehouses):
    small = warehouses["small"]
    truth = small.data / "truth/injected_faults.csv"
    faults = duckdb.sql(f"select fault, station_id, measurement_date from '{truth}'").fetchall()
    expected_status = {(s, d): {"missing_file": "never_sent", "withdrawal": "withdrawn"}.get(f) for f, s, d in faults}

    hourly = {}
    for station, day, *values in small.query(
        "select station_id, measurement_date, oxygen_mg_l, temperature_c, salinity_psu, nitrate_umol_l"
        " from fct_environment_hourly"
    ):
        hourly.setdefault((station, day), []).append(values)

    daily = small.query("select * exclude (delivery_id, updated_at_utc) from fct_environment_daily")
    assert len(daily) == 4 * 14
    assert Counter(row[2] for row in daily) == {"received": 54, "never_sent": 1, "withdrawn": 1}
    for station, day, status, reported, valid, low, mean, lowest, *other_means in daily:
        assert status == (expected_status.get((station, day)) or "received")
        rows = hourly.get((station, day), [])
        columns = [[v for v in column if v is not None] for column in zip(*rows, strict=True)] or [[]] * 4
        oxygen = columns[0]
        assert (reported, valid, low) == (len(rows), len(oxygen), sum(v < 4 for v in oxygen))
        assert lowest == min(oxygen, default=None)
        for actual, column in zip((mean, *other_means), columns, strict=True):
            assert actual == (pytest.approx(float(sum(column) / len(column)), abs=0.00051) if column else None)


@pytest.mark.parametrize("offset", range(len(STATUS_CASES)), ids=[case[0] for case in STATUS_CASES])
def test_daily_status(warehouses, offset):
    day = date(2025, 1, 1) + timedelta(days=offset)
    assert warehouses["examples"].query(
        f"select day_status from fct_environment_daily where station_id = 'ST-41' and measurement_date = '{day}'"
    ) == [(STATUS_CASES[offset][2],)]


def test_dates_cover_the_whole_period(warehouses):
    assert warehouses["small"].query("select min(date_day), max(date_day), count(*) from dim_date") == [
        (date(2025, 1, 1), date(2025, 1, 14), 14)
    ]


def test_is_weekend(warehouses):
    days = warehouses["small"].query("select date_day, is_weekend from dim_date order by date_day")
    assert [day.day for day, is_weekend in days if is_weekend] == [4, 5, 11, 12]  # 1 January 2025 was a Wednesday


@pytest.mark.parametrize("first_station", [1, 21], ids=["no row", "failed sensor"])
@pytest.mark.parametrize("index", range(8), ids=[example["pattern"] for example in EXAMPLES])
def test_event_examples(warehouses, index, first_station):
    example = EXAMPLES[index]
    found = warehouses["examples"].query(f"""
        select started_at_utc, start_confirmed_at_utc, ended_at_utc, end_confirmed_at_utc, status
        from fct_oxygen_events where station_id = 'ST-{first_station + index:02d}'
    """)
    # The pattern fills the last hours of the day, so its hour 1 is this hour of the clock.
    first_hour = 24 - len(example["pattern"])
    numbered = [
        tuple(v.hour - first_hour + 1 if isinstance(v, datetime) else v for v in event) for event in found
    ]
    event = example["event"]
    assert numbered == ([] if event is None else [(
        event["start_hour"], event["confirmed_hour"], event.get("end_hour"), event.get("end_confirmed_hour"),
        event["status"],
    )])


def events_by_hand(states: str) -> list[dict]:
    """The event rule again, as a plain loop over the hours. Written separately from the SQL."""
    events, event, low_hours, missing = [], None, [], 0
    for hour, state in enumerate(states):
        missing = missing + 1 if state == "-" else 0
        if event is None:
            if state == "L":
                low_hours.append(hour)
                if len(low_hours) == 6:
                    event = {"start": low_hours[0], "confirmed": hour, "end": None, "end_confirmed": None}
                    events.append(event | {"status": "active"})
            elif state == "H" or missing == 3:
                low_hours = []
        elif states[hour - 1 : hour + 1] == "HH":
            events[-1] |= {"end": hour - 1, "end_confirmed": hour, "status": "ended"}
            event, low_hours = None, []
        elif missing == 3:
            events[-1] |= {"status": "end_unknown"}
            event, low_hours = None, []
    return events


def test_events_match_a_separate_version_of_the_rule(warehouses):
    first_hour = datetime(2025, 1, 1)
    expected = []
    for station, (states, values) in random_timelines().items():
        events = events_by_hand(states)
        for event, following in zip(events, [*events[1:], None], strict=True):
            stop = event["end"]
            if event["status"] == "active":
                stop = len(states)
            elif event["status"] == "end_unknown":
                stop = states.index("---", event["confirmed"])
            inside = range(event["start"], stop)
            last_reading = max(h for h in inside if states[h] != "-")
            if event["end"] is None:
                inside = range(event["start"], last_reading + 1)
            assert following is None or following["start"] >= stop
            time = lambda hour: None if hour is None else first_hour + timedelta(hours=hour)
            expected.append((
                station, event["status"], *(time(event[k]) for k in ("start", "confirmed", "end", "end_confirmed")),
                time(last_reading),
                sum(states[h] == "L" for h in inside),
                sum(states[h] == "-" for h in inside),
                min(Decimal(values[h][0]) for h in inside if states[h] == "L"),
            ))
    actual = warehouses["random"].query("""
        select station_id, status, started_at_utc, start_confirmed_at_utc, ended_at_utc, end_confirmed_at_utc,
            last_reading_at_utc, low_hours, missing_hours, min_oxygen_mg_l
        from fct_oxygen_events
    """)
    statuses = Counter(event[1] for event in expected)
    assert min(statuses[s] for s in ("active", "ended", "end_unknown")) >= 10
    assert sorted(actual, key=str) == sorted(expected, key=str)


def test_event_comparison_recognises_every_result(tmp_path):
    """The generated data has no split or extra events, so check those with made-up ones."""
    (tmp_path / "truth").mkdir()
    (tmp_path / "truth/planted_events.csv").write_text(
        "station_id,kind,start_utc,first_normal_hour_utc,hours\n"
        "ST-01,event,2025-01-01T00:00:00Z,2025-01-01T10:00:00Z,10\n"  # matched exactly
        "ST-02,event,2025-01-01T00:00:00Z,2025-01-01T20:00:00Z,20\n"  # split
        "ST-03,event,2025-01-01T00:00:00Z,2025-01-01T10:00:00Z,10\n"  # missed
        "ST-04,short_dip,2025-01-01T00:00:00Z,2025-01-01T05:00:00Z,5\n"  # detected, but not an event
        "ST-05,event,2025-01-01T00:00:00Z,,10\n"  # still going when the data stops
    )
    (tmp_path / "truth/injected_faults.csv").write_text(
        "fault,station_id,measurement_date,revision,delivery_id,path,expected_status,detail\n"
        "missing_file,ST-03,2025-01-01,,,,,never sent\n"
    )
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as connection:
        connection.execute("""
            create table fct_environment_hourly as
            select *, oxygen_mg_l < 4 as is_low_oxygen
            from (values
                ('ST-03', '2025-01-01 00:00'::timestamp, 3.90::decimal(4, 2)),
                ('ST-03', '2025-01-01 01:00', 4.10)
            ) as t(station_id, measured_at_utc, oxygen_mg_l);
            create table fct_oxygen_events as
            select * from (values
                ('a', 'ST-01', '2025-01-01 00:00'::timestamp, '2025-01-01 10:00'::timestamp,
                    '2025-01-01 09:00'::timestamp, 'ended'),
                ('b', 'ST-02', '2025-01-01 00:00', null, '2025-01-01 07:00', 'end_unknown'),
                ('c', 'ST-02', '2025-01-01 12:00', '2025-01-01 20:00', '2025-01-01 19:00', 'ended'),
                ('d', 'ST-04', '2025-01-01 00:00', '2025-01-01 07:00', '2025-01-01 06:00', 'ended'),
                ('e', 'ST-01', '2025-01-01 10:00', '2025-01-01 18:00', '2025-01-01 17:00', 'ended'),
                ('f', 'ST-05', '2025-01-01 00:00', null, '2025-01-01 09:00', 'active')
            ) as t(event_id, station_id, started_at_utc, ended_at_utc, last_reading_at_utc, status)
        """)
        planted, extra = compare_events(connection, tmp_path)
        assert [dip_under(connection, tmp_path, event_id) for event_id in extra] == [None, 5]
    missed = next(e for e in planted if e.station_id == "ST-03")
    assert (missed.hours_without_oxygen, missed.hours_read_high) == (8, 1)
    assert missed.cause == "readings lost and noise"
    assert {e.station_id: (e.result, e.is_exact) for e in planted} == {
        "ST-01": ("matched", True), "ST-02": ("split", False), "ST-03": ("missed", False), "ST-05": ("matched", True),
    }
    assert extra == ["e", "d"]  # "e" starts just as the planted event ends, so it is not the same one


@pytest.mark.full
def test_hard_size(tmp_path):
    generate(SIZES["hard"], tmp_path)
    ingest(tmp_path / "landing", Store(tmp_path / "ingested"))
    warehouse = build(tmp_path)
    assert warehouse.succeeded, warehouse.log
    with connect(tmp_path) as connection:
        rows, missing, unexpected = compare_hourly(connection, tmp_path)
        planted, _ = compare_events(connection, tmp_path)
    assert rows > 60_000 and (missing, unexpected) == (0, 0)
    # No target score here either. The results are reported in docs/data-model.md.
    assert len(planted) == 180


@pytest.mark.full
def test_full_size(tmp_path):
    data = tmp_path / "full"
    generate(SIZES["full"], data)
    ingest(data / "landing", Store(data / "ingested"))
    mistaken = tmp_path / "mistake"
    shutil.copytree(data, mistaken, ignore=shutil.ignore_patterns("landing"))
    project = project_with_the_revision_mistake(tmp_path / "project")
    with ThreadPoolExecutor() as pool:
        runs = pool.submit(build, data), pool.submit(build, mistaken, project)
    warehouse, mistake = (run.result() for run in runs)

    assert warehouse.succeeded, warehouse.log
    with connect(data) as connection:
        assert compare_hourly(connection, data) == (254_204, 0, 0)
        planted, extra = compare_events(connection, data)
    statuses = dict(warehouse.query("select day_status, count(*) from fct_environment_daily group by all"))
    assert statuses == {"received": 10_638, "never_sent": 108, "withdrawn": 54}
    # No target score: only that the comparison covers everything, and that no event is made up.
    assert len(planted) == 240
    assert extra == []

    assert not mistake.succeeded
    assert mistake.failed_tests == {"assert_no_replaced_readings"}
    with connect(mistaken) as connection:
        assert compare_hourly(connection, mistaken) == (255_500, 0, 1_296)
