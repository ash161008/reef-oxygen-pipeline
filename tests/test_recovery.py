"""Bad files, odd dates, failed builds and changed settings, through the real pipeline.

Each scenario runs dbt several times, so the scenarios run side by side and the tests look at what
they recorded.
"""

import json
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import date

import duckdb
import pytest
from helpers import GOOD, delivery_text, land, write_stations

from reef_pipeline.evaluate import connect
from reef_pipeline.replay import daily_run, dbt_build
from reef_pipeline.report import report

LOW = ("3.90", *GOOD[1:])


def query(data, sql):
    with connect(data) as warehouse:
        return warehouse.execute(sql).fetchall()


def send(data, arrived, name, **options):
    land(data / "landing", arrived, name, delivery_text(delivery_id=name, **options))


def statuses(data):
    return {(station, str(day)): status for station, day, status in query(
        data, "select station_id, measurement_date, day_status from fct_environment_daily")}


def refusal(action, *arguments):
    """The error message, or None if it worked."""
    try:
        action(*arguments)
    except RuntimeError as error:
        return str(error)


def bad_files(data):
    """Three misplaced files arrive with good ones. Later the station is added and all are sent again."""
    write_stations(data, "ST-01", last="2025-01-10")
    send(data, "2025-01-02", "good-1")
    send(data, "2025-01-02", "unknown", station="ST-02")
    send(data, "2025-01-02", "outside", day="2024-12-31")
    send(data, "2025-01-02", "early", day="2025-01-02", hours=range(5))
    yield "bad", daily_run(data)
    send(data, "2025-01-03", "good-2", day="2025-01-02")
    yield "next day", daily_run(data)
    yield "status", statuses(data)
    write_stations(data, "ST-01", "ST-02", last="2025-01-10")
    send(data, "2025-01-04", "unknown", station="ST-02")
    yield "station added", daily_run(data)
    yield "final status", statuses(data)


def future_folder(data):
    """Without a date given, the real one is used. No folder from 2099 has arrived yet."""
    write_stations(data, "ST-01")
    send(data, "2025-01-02", "D1")
    send(data, "2099-01-01", "D3", day="2025-01-03")
    yield "report", daily_run(data)
    yield "status", statuses(data)
    yield "hourly", query(data, "select distinct delivery_id from fct_environment_hourly")
    send(data, "2025-01-04", "D2", day="2025-01-02")
    yield "caught up", daily_run(data)
    yield "final status", statuses(data)


def given_date(data):
    write_stations(data, "ST-01", "ST-02")
    send(data, "2025-01-02", "D1")
    send(data, "2025-01-06", "D5", day="2025-01-05")
    yield "2nd", daily_run(data, today=date(2025, 1, 2))
    yield "status", statuses(data)
    yield "3rd", daily_run(data, today=date(2025, 1, 3))
    land(data / "landing", "2025-01-04", "junk", "junk\n")
    send(data, "2025-01-04", "unknown", station="ST-99")
    yield "4th", daily_run(data, today=date(2025, 1, 4))
    send(data, "2025-01-05", "bad", day="2025-01-04", values=("ERR", *GOOD[1:]))
    yield "5th", daily_run(data, today=date(2025, 1, 5))
    yield "6th", daily_run(data, today=date(2025, 1, 6))
    yield "no date", daily_run(data)


def threshold(data):
    """Every reading is 3.90, so a threshold of 3.5 changes every hour from low to not low."""
    write_stations(data, "ST-01", last="2025-01-02")
    send(data, "2025-01-03", "D1", values=LOW)
    send(data, "2025-01-03", "D2", day="2025-01-02", values=LOW)
    daily_run(data)
    counts = """
        select (select count(*) from fct_environment_hourly where is_low_oxygen),
            (select sum(low_oxygen_hours) from fct_environment_daily), (select count(*) from fct_oxygen_events)
    """
    yield "before", query(data, counts)
    changed = ("--vars", "{low_oxygen_mg_l: 3.5}")
    dbt_build(data, "--full-refresh", "--select", "+fct_environment_hourly", "--indirect-selection", "cautious",
              *changed)
    yield "interrupted", query(data, counts)
    yield "refusal", refusal(report, data)
    dbt_build(data, *changed)
    yield "repaired", query(data, counts)
    dbt_build(data)  # changed back, without a full rebuild
    yield "changed back", query(data, counts)


def failed_builds(data):
    write_stations(data, "ST-01")
    send(data, "2025-01-02", "D1")
    daily_run(data)

    stations = data / "reference/stations.csv"
    good = stations.read_text()
    stations.write_text(good.replace("Lagoon", "Nowhere"))
    yield "build", refusal(dbt_build, data)
    yield "failed", refusal(report, data)
    stations.write_text(good)
    for name, options in {
        "one table": ("--select", "fct_oxygen_events"),
        "no tests": ("--exclude", "resource_type:test"),
        "one test left out": ("--exclude", "assert_daily_matches_hourly"),
    }.items():
        dbt_build(data)
        yield f"{name}, before", refusal(report, data)
        dbt_build(data, *options)
        yield name, refusal(report, data)


def empty_start(options):
    def scenario(data):
        write_stations(data, "ST-01")
        send(data, "2025-01-02", "empty", **options)
        yield "first", daily_run(data)
        yield "status", statuses(data)
        yield "types", query(data, "select column_name, column_type from (describe fct_environment_hourly)")
        send(data, "2025-01-03", "D2", day="2025-01-02")
        yield "second", daily_run(data)
        yield "hours", query(data, "select count(*) from fct_environment_hourly")
        yield "types after", query(data, "select column_name, column_type from (describe fct_environment_hourly)")
        dbt_build(data, "--full-refresh")
        yield "types rebuilt", query(data, "select column_name, column_type from (describe fct_environment_hourly)")
    return scenario


def disagreement(column):
    """Someone or something changed one daily value. The build must not pass."""
    def scenario(data):
        write_stations(data, "ST-01")
        send(data, "2025-01-02", "D1", values={hour: LOW if hour < 12 else GOOD for hour in range(24)})
        daily_run(data)
        with duckdb.connect(str(data / "warehouse.duckdb")) as warehouse:
            warehouse.execute(f"update fct_environment_daily set {column} = {column} - 1")
        yield "build", refusal(dbt_build, data)
        yield "report", refusal(report, data)
    return scenario


def confirmation(data):
    states = {"L": LOW, "H": GOOD}
    rows = lambda pattern: {hour: states[state] for hour, state in enumerate(pattern) if state != "-"}
    write_stations(data, "ST-01")
    send(data, "2025-01-02", "D1", values=rows("LLLLLL-LHH"))
    yield "first", daily_run(data)
    send(data, "2025-01-03", "D2", revision=2, values=rows("L-LLLLLLHH"))
    yield "moved", daily_run(data)


DISAGREEMENTS = ("low_oxygen_hours", "valid_oxygen_hours", "min_oxygen_mg_l")
SCENARIOS = {
    "bad files": bad_files,
    "future folder": future_folder,
    "given date": given_date,
    "threshold": threshold,
    "failed builds": failed_builds,
    "withdrawn first": empty_start({"hours": []}),
    "rejected first": empty_start({"values": ("ERR", *GOOD[1:])}),
    "confirmation": confirmation,
    **{column: disagreement(column) for column in DISAGREEMENTS},
}


@pytest.fixture(scope="module")
def runs(tmp_path_factory):
    root = tmp_path_factory.mktemp("recovery")

    def run(name):
        """What the scenario recorded. If it stops with an error, only its own tests fail."""
        recorded = {}
        try:
            for step, value in SCENARIOS[name](root / name.replace(" ", "-")):
                recorded[step] = value
        except Exception as error:
            recorded["error"] = error
        return recorded

    with ThreadPoolExecutor(max_workers=6) as pool:
        recorded = dict(zip(SCENARIOS, pool.map(run, SCENARIOS), strict=True))

    def get(name):
        if "error" in recorded[name]:
            raise recorded[name]["error"]
        return recorded[name]
    return get


def test_bad_files_do_not_block_good_ones(runs):
    steps = runs("bad files")
    assert steps["bad"].files == {"accepted": 1, "rejected": 3}
    reasons = "\n".join(steps["bad"].rejected)
    assert all(reason in reasons for reason in ("not on the station list", "outside the dates", "had not finished"))
    assert steps["next day"].files == {"accepted": 1}
    assert steps["status"] == {("ST-01", "2025-01-01"): "received", ("ST-01", "2025-01-02"): "received"}


def test_file_sent_again_after_its_station_is_added_is_used(runs):
    steps = runs("bad files")
    assert steps["station added"].files == {"accepted": 1}
    assert steps["final status"]["ST-02", "2025-01-01"] == "received"
    assert steps["final status"]["ST-02", "2025-01-03"] == "never_sent"


def test_folder_dated_in_the_future_does_not_move_the_expected_dates(runs):
    steps = runs("future folder")
    assert steps["status"] == {("ST-01", "2025-01-01"): "received"}
    assert steps["report"].files == {"accepted": 2}
    assert steps["report"].quiet == []


def test_delivery_for_a_later_day_waits_until_the_day_is_expected(runs):
    steps = runs("future folder")
    assert steps["report"].waiting == 1
    assert steps["hourly"] == [("D1",)]
    assert list(steps["final status"].values()) == ["received"] * 3


def test_given_date_limits_the_expected_dates(runs):
    steps = runs("given date")
    assert set(steps["status"]) == {("ST-01", "2025-01-01"), ("ST-02", "2025-01-01")}
    assert steps["6th"].days.now == 2 * 5


def test_warning_when_no_station_has_sent_anything(runs):
    steps = runs("given date")
    assert steps["2nd"].warning is None
    assert steps["3rd"].warning == "no station has sent anything on 2025-01-03. Last file: 2025-01-02"
    assert "Warning: no station" in str(steps["3rd"])
    assert "2025-01-04" in steps["4th"].warning  # junk and an unknown station are not a sign of life
    assert steps["5th"].warning is None  # a rejected file from a known station is
    assert steps["6th"].warning is None
    assert steps["no date"].warning is None


def test_interrupted_threshold_change_is_repaired(runs):
    steps = runs("threshold")
    assert steps["before"] == [(48, 48, 1)]
    assert steps["interrupted"] == [(0, 48, 1)]
    assert "Run dbt build first" in steps["refusal"]
    assert steps["repaired"] == [(0, 0, 0)]


def test_threshold_change_needs_no_full_rebuild(runs):
    assert runs("threshold")["changed back"] == [(48, 48, 1)]


@pytest.mark.parametrize("column", DISAGREEMENTS)
def test_daily_value_that_disagrees_with_the_hourly_rows_fails(runs, column):
    steps = runs(column)
    assert re.search("FAIL 1 assert_daily_matches_hourly", steps["build"] or "")
    assert "Run dbt build first" in steps["report"]


def test_report_refuses_after_a_failed_build(runs):
    steps = runs("failed builds")
    assert "dbt build failed" in steps["build"]
    assert "Run dbt build first" in (steps["failed"] or "")


@pytest.mark.parametrize("name", ["one table", "no tests", "one test left out"])
def test_report_refuses_after_a_partial_build(runs, name):
    steps = runs("failed builds")
    assert steps[f"{name}, before"] is None  # a complete build makes it work again
    assert "Run dbt build first" in (steps[name] or "")


@pytest.mark.parametrize(("name", "status"), [("withdrawn first", "withdrawn"), ("rejected first", "rejected_only")])
def test_first_load_without_readings(runs, name, status):
    steps = runs(name)
    assert steps["status"] == {("ST-01", "2025-01-01"): status}
    assert steps["second"].days.now == 2
    assert steps["hours"] == [(24,)]
    assert steps["types"] == steps["types after"] == steps["types rebuilt"]


def test_report_shows_a_changed_confirmation_time(runs):
    steps = runs("confirmation")
    assert len(steps["first"].events.added) == 1
    (change,) = steps["moved"].events.changed
    assert "start confirmed 2025-01-01 05:00 -> 2025-01-01 06:00" in change


def test_first_report_after_an_upgrade_does_not_invent_changes(tmp_path):
    """Older snapshots have fewer event columns."""
    write_stations(tmp_path, "ST-01")
    send(tmp_path, "2025-01-02", "D1", values=LOW)
    daily_run(tmp_path)
    snapshot = tmp_path / "last_report.json"
    saved = json.loads(snapshot.read_text())
    saved["events"] = [event[:7] for event in saved["events"]]
    snapshot.write_text(json.dumps(saved))
    result = report(tmp_path)
    assert (result.events.now, result.events.changed) == (1, [])
