"""The run report, the daily replay and the late-correction demo, all through the real pipeline."""

import csv
import shutil
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from xml.etree import ElementTree

import pytest
from helpers import delivery_text, land
from test_incremental import contents, full_rebuild
from warehouse import Warehouse

from reef_pipeline.chart import draw
from reef_pipeline.demo import demo
from reef_pipeline.generate import SIZES, generate
from reef_pipeline.ingest import ingest
from reef_pipeline.replay import daily_run, dbt_build, replay
from reef_pipeline.report import report
from reef_pipeline.store import Store


def run_scenario(data):
    """Two stations. One goes quiet, and one run stops after ingesting."""
    (data / "reference").mkdir(parents=True)
    (data / "reference/stations.csv").write_text(
        "station_id,station_name,zone,depth_m,first_date,last_date\n"
        "ST-01,A,Lagoon,4,2025-01-01,2025-01-31\nST-02,B,Lagoon,4,2025-01-01,2025-01-31\n"
        "ST-03,C,Lagoon,4,2025-01-01,2025-01-31\n"
    )

    def send(arrived, station, day, name, **options):
        land(data / "landing", arrived, name, delivery_text(station=station, day=day, delivery_id=name, **options))

    reports = {}
    send("2025-01-02", "ST-01", "2025-01-01", "a1")
    send("2025-01-02", "ST-02", "2025-01-01", "b1")
    reports["first"] = daily_run(data)

    send("2025-01-04", "ST-01", "2025-01-02", "a2")
    send("2025-01-04", "ST-01", "2025-01-03", "a3")
    ingest(data / "landing", Store(data / "ingested"))
    with pytest.raises(RuntimeError, match="Run dbt build first"):
        report(data)
    dbt_build(data)  # and then it stops, before the report

    send("2025-01-05", "ST-01", "2025-01-04", "a4")
    send("2025-01-05", "ST-02", "2025-01-02", "b2", hours=[1, 1])  # rejected
    send("2025-01-05", "ST-01", "2025-01-01", "a1-again")
    reports["after a stopped run"] = daily_run(data)
    reports["nothing new"] = daily_run(data)
    return reports


@pytest.fixture(scope="module")
def runs(tmp_path_factory):
    root = tmp_path_factory.mktemp("report")
    generate(SIZES["small"], root / "source")
    with ThreadPoolExecutor() as pool:
        replayed = pool.submit(lambda: dict(replay(root / "source", root / "replayed")))
        shown = pool.submit(demo, root / "demo")
        scenario = pool.submit(run_scenario, root / "scenario")
    return {"root": root, "replay": replayed.result(), "demo": shown.result(), "scenario": scenario.result()}


def sizes(changes):
    return len(changes.added), len(changes.changed), len(changes.removed)


def test_replayed_reports_add_up_to_the_answer_key(runs):
    reports = list(runs["replay"].values())
    landing = runs["root"] / "source/landing"
    assert [sum(r.files.values()) for r in reports] == [len(list(f.iterdir())) for f in sorted(landing.iterdir())]

    with open(runs["root"] / "source/truth/injected_faults.csv", newline="") as handle:
        faults = Counter(row["expected_status"] for row in csv.DictReader(handle))
    total = sum((r.files for r in reports), Counter())
    assert total["rejected"] == faults["rejected"] == sum(len(r.rejected) for r in reports)
    assert total["duplicate"] == faults["duplicate"]
    assert total["accepted"] == len(list(landing.rglob("*.csv"))) - faults["rejected"] - faults["duplicate"]
    assert sum(r.not_used for r in reports) == 1  # the older revision that arrives last

    for name in ("days", "events"):
        for earlier, later in zip(reports, reports[1:], strict=False):
            assert getattr(earlier, name).now == getattr(later, name).before
    assert reports[-1].days.now == 4 * 14
    assert reports[-1].events.now == 8


def test_replay_ends_like_a_full_rebuild(runs):
    replayed = runs["root"] / "replayed"
    assert contents(Warehouse(replayed, True, set(), "")) == contents(full_rebuild(replayed))


def test_station_without_yesterdays_file_is_quiet(runs):
    assert runs["replay"]["2025-01-11"].quiet == [("ST-02", 1)]  # its file for the 10th arrives on the 20th
    assert runs["replay"]["2025-01-12"].quiet == []


def test_late_correction_removes_an_event_for_good(runs):
    first, corrected, resent = (result for _, result in runs["demo"])
    assert sizes(first.events) == (1, 0, 0)
    assert sizes(corrected.events) == (0, 0, 1)
    assert sizes(corrected.days) == (0, 1, 0)
    assert resent.files == {"duplicate": 1}
    assert sizes(resent.events) == sizes(resent.days) == (0, 0, 0)
    assert resent.events.now == 0


def test_report_covers_a_run_that_stopped_early(runs):
    result = runs["scenario"]["after a stopped run"]
    assert (result.files_before, result.files_now) == (2, 7)
    assert result.files == {"accepted": 3, "duplicate": 1, "rejected": 1}
    # Three stations and the 2nd to the 4th. All of them are new since the last report.
    assert sizes(result.days) == (9, 0, 0)
    # A rejected file is still a sign of life, so ST-02 has been silent since the 2nd. ST-03 never sent.
    assert result.quiet == [("ST-02", 2), ("ST-03", 4)]


def test_nothing_new_changes_nothing(runs):
    result = runs["scenario"]["nothing new"]
    assert not result.files
    assert sizes(result.days) == sizes(result.events) == (0, 0, 0)


def test_counts_that_do_not_add_up_are_an_error(runs, tmp_path):
    shutil.copytree(runs["root"] / "demo", tmp_path / "data")
    snapshot = tmp_path / "data/last_report.json"
    snapshot.write_text(snapshot.read_text().replace('"files": 5', '"files": 6'))
    with pytest.raises(RuntimeError, match="files do not add up"):
        report(tmp_path / "data")


def test_chart_leaves_a_gap_where_a_reading_is_missing(runs):
    svg = ElementTree.fromstring(draw(runs["root"] / "replayed", "ST-04-20250102T16"))
    line = svg.find("{http://www.w3.org/2000/svg}path").get("d")
    assert line.count("M") > 1  # each M starts a new piece of line
    with pytest.raises(ValueError, match="known end"):
        draw(runs["root"] / "replayed", "ST-01-20250114T09")  # still active
