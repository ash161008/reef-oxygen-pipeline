import csv
from collections import Counter
from dataclasses import replace

import pytest

from reef_pipeline.contract import CSV_COLUMNS
from reef_pipeline.generate import FAULT_RATES, SIZES, generate, simulate
from reef_pipeline.ingest import ingest
from reef_pipeline.store import Store

SMALL = SIZES["small"]


def files(folder):
    return {p.relative_to(folder).as_posix(): p.read_bytes() for p in folder.rglob("*") if p.is_file()}


def read_csv(path):
    with open(path, newline="") as handle:
        return list(csv.DictReader(handle))


@pytest.fixture(scope="module")
def data(tmp_path_factory):
    out = tmp_path_factory.mktemp("generated")
    generate(SMALL, out)
    return out


def test_full_size_has_259200_station_hours_before_faults():
    simulation = simulate(SIZES["full"])
    assert len(simulation.readings) == 60
    assert sum(len(hours) for hours in simulation.readings.values()) == 259_200


def test_same_seed_gives_same_data(data, tmp_path):
    generate(SMALL, tmp_path / "again")
    generate(replace(SMALL, seed=7), tmp_path / "other")
    assert files(tmp_path / "again") == files(data)
    assert files(tmp_path / "other") != files(data)


def test_will_not_overwrite_existing_data(data):
    with pytest.raises(FileExistsError):
        generate(SMALL, data)


def test_low_oxygen_happens_exactly_where_it_was_planted():
    simulation = simulate(SMALL)
    planted = {(p.station_id, h) for p in simulation.planted for h in range(p.first_low, p.first_low + p.hours)}
    low = {(s, h) for s, hours in simulation.readings.items() for h, row in enumerate(hours) if float(row[0]) < 4}
    assert low == planted
    assert Counter(p.kind for p in simulation.planted) == {"event": 8, "short_dip": 12}
    assert sum(p.ongoing_at_end for p in simulation.planted) == 1


def test_hard_size_is_only_ambiguous_because_of_noise():
    without_noise = simulate(replace(SIZES["hard"], oxygen_noise=0))
    planted = {(p.station_id, h) for p in without_noise.planted for h in range(p.first_low, p.first_low + p.hours)}
    low = lambda run: {(s, h) for s, hours in run.readings.items() for h, row in enumerate(hours) if float(row[0]) < 4}
    assert low(without_noise) == planted
    assert {p.hours for p in without_noise.planted if p.kind == "event"} == set(range(6, 19))
    assert {p.hours for p in without_noise.planted if p.kind == "short_dip"} == {3, 4, 5}

    noisy = simulate(SIZES["hard"])
    assert noisy.planted == without_noise.planted
    assert low(noisy) - planted and planted - low(noisy)  # wrong in both directions


def test_oxygen_follows_a_day_night_cycle():
    hours = simulate(replace(SMALL, events_per_station=0, dips_per_station=0)).readings["ST-01"]
    average = lambda hour: sum(float(row[0]) for row in hours[hour::24]) / SMALL.days
    assert average(15) - average(3) > 1.5


def test_station_list_covers_every_station(data):
    stations = read_csv(data / "reference/stations.csv")
    assert [row["station_id"] for row in stations] == ["ST-01", "ST-02", "ST-03", "ST-04"]
    assert {(row["first_date"], row["last_date"]) for row in stations} == {("2025-01-01", "2025-01-14")}
    assert len({row["station_name"] for row in stations}) == 4


def test_every_fault_is_included(data):
    assert {row["fault"] for row in read_csv(data / "truth/injected_faults.csv")} == set(FAULT_RATES)


@pytest.mark.parametrize("batch_size", [7, 2000])
def test_ingest_matches_the_answer_key(data, tmp_path, batch_size):
    store = Store(tmp_path / "ingested")
    originals = files(data / "landing")
    ingest(data / "landing", store, batch_size)
    assert files(data / "landing") == originals

    faults = {row["path"]: row["expected_status"] for row in read_csv(data / "truth/injected_faults.csv")}
    statuses = {row["path"]: row["status"] for row in store.read_manifest().to_pylist()}
    assert statuses == {path: faults.get(path, "accepted") for path in originals}

    text = lambda value: "" if value is None else str(value)
    actual = sorted(
        (r["station_id"], f"{r['measured_at']:%Y-%m-%dT%H:%M:%SZ}", *(text(r[c]) for c in CSV_COLUMNS[1:]),
         str(r["revision"]), r["delivery_id"])
        for r in store.read_readings().to_pylist()
    )
    expected = sorted(tuple(r.values()) for r in read_csv(data / "truth/expected_accepted_readings.csv"))
    assert actual == expected
