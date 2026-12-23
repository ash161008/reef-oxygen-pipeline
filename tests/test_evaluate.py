"""The comparison with the answer key, on small made-up cases."""

import subprocess
import sys

import duckdb

from reef_pipeline.evaluate import compare_events, compare_hourly, connect

HOURLY = "station_id,measured_at,oxygen_mg_l,temperature_c,salinity_psu,nitrate_umol_l,revision,delivery_id\n"


def write_truth(data, accepted="", planted=""):
    (data / "truth").mkdir(parents=True)
    (data / "truth/expected_accepted_readings.csv").write_text(HOURLY + accepted)
    (data / "truth/injected_faults.csv").write_text(
        "fault,station_id,measurement_date,revision,delivery_id,path,expected_status,detail\n"
        "missing_file,ST-09,2025-01-01,,,,,never sent\n"
    )
    (data / "truth/planted_events.csv").write_text(
        "station_id,kind,start_utc,first_normal_hour_utc,hours\n" + planted
    )


def write_tables(data, revision=10, events=""):
    with duckdb.connect(str(data / "warehouse.duckdb")) as warehouse:
        warehouse.execute(f"""
            create table fct_environment_hourly as
            select 'ST-01' as station_id, '2025-01-01 00:00'::timestamp as measured_at_utc,
                7.00::decimal(4, 2) as oxygen_mg_l, 26.00::decimal(4, 2) as temperature_c,
                30.00::decimal(4, 2) as salinity_psu, 0.200::decimal(5, 3) as nitrate_umol_l,
                {revision} as revision, 'D{revision}' as delivery_id, false as is_low_oxygen;
            create table fct_oxygen_events (event_id text, station_id text, started_at_utc timestamp,
                ended_at_utc timestamp, last_reading_at_utc timestamp, status text);
        """)
        if events:
            warehouse.execute(f"insert into fct_oxygen_events values {events}")


ACCEPTED = "".join(f"ST-01,2025-01-01T00:00:00Z,7.00,26.00,30.00,0.200,{revision},D{revision}\n"
                   for revision in (2, 9, 10))


def test_revision_10_is_newer_than_revision_9(tmp_path):
    write_truth(tmp_path, ACCEPTED)
    write_tables(tmp_path)
    with connect(tmp_path) as warehouse:
        assert compare_hourly(warehouse, tmp_path) == (1, 0, 0)


def test_command_fails_only_when_hourly_readings_do_not_match(tmp_path):
    for revision, exit_code in ((10, 0), (9, 1)):
        data = tmp_path / str(revision)
        write_truth(data, ACCEPTED)
        write_tables(data, revision)
        done = subprocess.run([sys.executable, "-m", "reef_pipeline.evaluate", "--data", data],
                              capture_output=True, text=True)
        assert "Hourly readings: 1 rows" in done.stdout, done.stderr
        assert "False events: 0" in done.stdout  # the whole comparison is still shown
        assert done.returncode == exit_code
        assert ("do not match" in done.stderr) == bool(exit_code)


def test_one_detected_event_matches_only_one_planted_event(tmp_path):
    """It counts for the planted event it covers most of, whichever comes first."""
    write_truth(tmp_path, planted=(
        "ST-01,event,2025-01-01T00:00:00Z,2025-01-01T08:00:00Z,8\n"
        "ST-01,event,2025-01-02T00:00:00Z,2025-01-02T10:00:00Z,10\n"
        "ST-02,event,2025-01-01T00:00:00Z,2025-01-01T10:00:00Z,10\n"
        "ST-02,event,2025-01-02T00:00:00Z,2025-01-02T08:00:00Z,8\n"
    ))
    write_tables(tmp_path, events=", ".join(
        f"('{station}', '{station}', '2025-01-01 00:00', '2025-01-02 10:00', '2025-01-02 09:00', 'ended')"
        for station in ("ST-01", "ST-02")
    ))
    with connect(tmp_path) as warehouse:
        planted, extra = compare_events(warehouse, tmp_path)
    assert [(e.station_id, e.start.day, e.result) for e in planted] == [
        ("ST-01", 1, "missed"), ("ST-01", 2, "matched"), ("ST-02", 1, "matched"), ("ST-02", 2, "missed"),
    ]
    assert extra == []
