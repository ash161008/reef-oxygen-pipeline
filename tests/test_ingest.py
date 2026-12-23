import os
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest
from helpers import GOOD, delivery_text, land

from reef_pipeline.contract import MANIFEST_SCHEMA, MEASUREMENTS, READINGS_SCHEMA
from reef_pipeline.ingest import ingest
from reef_pipeline.store import Store

CHANGED = ("5.50", *GOOD[1:])


@pytest.fixture
def landing(tmp_path):
    return tmp_path / "landing"


@pytest.fixture
def store(tmp_path):
    return Store(tmp_path / "ingested")


def manifest(store):
    return store.read_manifest().to_pylist()


def stored(store):
    """What was stored, without the details that depend on how files were split into batches."""
    return sorted(tuple(row.values()) for row in store.read_readings().to_pylist())


def test_types_survive_parquet(landing, store):
    land(landing, "2025-01-02", "D1", delivery_text(values=("4.00", "", *GOOD[2:])))
    ingest(landing, store)
    table = store.read_readings()
    assert table.schema.equals(READINGS_SCHEMA)
    assert store.read_manifest().schema.equals(MANIFEST_SCHEMA)
    assert [table.schema.field(m.column).metadata[b"unit"].decode() for m in MEASUREMENTS] == [
        m.unit for m in MEASUREMENTS
    ]
    assert table.to_pylist()[0] == {
        "station_id": "ST-01",
        "measured_at": datetime(2025, 1, 1, tzinfo=UTC),
        "oxygen_mg_l": Decimal("4.00"),
        "temperature_c": None,
        "salinity_psu": Decimal("35.00"),
        "nitrate_umol_l": Decimal("0.500"),
        "revision": 1,
        "delivery_id": "D1",
    }


def test_loading_twice_adds_nothing(landing, store):
    land(landing, "2025-01-02", "D1", delivery_text())
    assert ingest(landing, store) == {"accepted": 1}
    before = {p: p.read_bytes() for p in store.root.rglob("*.parquet")}
    assert not ingest(landing, store)
    assert {p: p.read_bytes() for p in store.root.rglob("*.parquet")} == before


def test_same_revision_and_readings_is_a_duplicate(landing, store):
    land(landing, "2025-01-02", "D1", delivery_text())
    land(landing, "2025-01-03", "D1", delivery_text())  # the same file again
    land(landing, "2025-01-04", "D2", delivery_text(delivery_id="D2"))  # same readings, new ID
    assert ingest(landing, store) == {"accepted": 1, "duplicate": 2}
    assert store.read_readings().num_rows == 24


@pytest.mark.parametrize("batch_size", [1, 10])
def test_same_revision_with_different_readings_is_rejected(landing, store, batch_size):
    land(landing, "2025-01-02", "D1", delivery_text())
    land(landing, "2025-01-03", "D2", delivery_text(delivery_id="D2", values=CHANGED))
    assert ingest(landing, store, batch_size) == {"accepted": 1, "rejected": 1}
    assert set(store.read_readings()["delivery_id"].to_pylist()) == {"D1"}


def test_older_revision_arriving_last_is_stored_but_not_newest(landing, store):
    land(landing, "2025-01-02", "D2", delivery_text(revision=2, delivery_id="D2", values=CHANGED))
    ingest(landing, store)
    land(landing, "2025-01-09", "D1", delivery_text())
    ingest(landing, store)
    assert [(r["revision"], r["status"], r["newest_when_loaded"]) for r in manifest(store)] == [
        (2, "accepted", True),
        (1, "accepted", False),
    ]
    assert store.read_readings().num_rows == 48


def test_bad_correction_leaves_the_earlier_revision(landing, store):
    land(landing, "2025-01-02", "D1", delivery_text())
    ingest(landing, store)
    before = stored(store)
    land(landing, "2025-01-03", "D2", delivery_text(revision=2, delivery_id="D2", values=("ERR", *GOOD[1:])))
    assert ingest(landing, store) == {"rejected": 1}
    assert stored(store) == before
    entry = manifest(store)[-1]
    assert "not a number" in entry["reason"]
    assert (entry["rows_in_file"], entry["rows_stored"], entry["newest_when_loaded"]) == (24, 0, False)

    # A rejected revision number is still free for a fixed file.
    land(landing, "2025-01-04", "D3", delivery_text(revision=2, delivery_id="D3", values=CHANGED))
    assert ingest(landing, store) == {"accepted": 1}


def test_withdrawal_is_accepted_with_no_rows(landing, store):
    land(landing, "2025-01-02", "D1", delivery_text())
    land(landing, "2025-01-03", "D2", delivery_text(revision=2, delivery_id="D2", hours=[]))
    assert ingest(landing, store) == {"accepted": 2}
    entry = manifest(store)[-1]
    assert (entry["revision"], entry["rows_stored"], entry["newest_when_loaded"]) == (2, 0, True)


def test_delivery_id_cannot_be_reused(landing, store):
    land(landing, "2025-01-02", "a", delivery_text())
    land(landing, "2025-01-03", "b", delivery_text(day="2025-01-02"))
    assert ingest(landing, store) == {"accepted": 1, "rejected": 1}


def test_partitions_follow_the_measurement_month(landing, store):
    land(landing, "2025-02-05", "D1", delivery_text(day="2025-01-31"))
    land(landing, "2025-02-05", "D2", delivery_text(day="2025-02-01", delivery_id="D2"))
    ingest(landing, store)
    assert sorted(p.name for p in store.readings.iterdir()) == ["month=2025-01", "month=2025-02"]
    assert manifest(store)[0]["arrived_on"] == date(2025, 2, 5)


def test_files_are_written_per_batch_not_per_delivery(landing, store):
    for day in range(1, 11):
        land(landing, "2025-01-20", f"D{day}", delivery_text(day=f"2025-01-{day:02d}", delivery_id=f"D{day}"))
    ingest(landing, store, batch_size=5)
    assert len(list(store.readings.rglob("*.parquet"))) == 2


def test_changed_original_stops_the_run(landing, store):
    land(landing, "2025-01-02", "D1", delivery_text())
    ingest(landing, store)
    land(landing, "2025-01-02", "D1", delivery_text(values=CHANGED))
    with pytest.raises(RuntimeError, match="must never change"):
        ingest(landing, store)


def test_only_one_ingest_at_a_time(landing, store):
    land(landing, "2025-01-02", "D1", delivery_text())
    with store.lock(), pytest.raises(RuntimeError, match="already using"):
        ingest(landing, Store(store.root))


class Crash(BaseException):
    """Stands in for the process being killed."""


# With one file per batch and two months, each batch does two renames: readings, then manifest.
@pytest.mark.parametrize("after_rename", [False, True])
@pytest.mark.parametrize("crash_at", [1, 2, 3, 4])
def test_interrupted_write_recovers(tmp_path, landing, store, monkeypatch, crash_at, after_rename):
    land(landing, "2025-01-02", "D1", delivery_text())
    land(landing, "2025-02-02", "D2", delivery_text(day="2025-02-01", delivery_id="D2"))
    clean = Store(tmp_path / "clean")
    ingest(landing, clean, batch_size=1)

    real_replace, calls = os.replace, 0

    def crashing_replace(source, target):
        nonlocal calls
        calls += 1
        if calls == crash_at and not after_rename:
            raise Crash
        real_replace(source, target)
        if calls == crash_at:
            raise Crash

    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", crashing_replace)
        with pytest.raises(Crash):
            ingest(landing, store, batch_size=1)

    # Before any repair, readers see whole committed batches only.
    completed_renames = crash_at if after_rename else crash_at - 1
    committed = completed_renames // 2
    assert store.read_manifest().num_rows == committed
    assert store.read_readings().num_rows == committed * 24

    ingest(landing, store, batch_size=1)
    assert stored(store) == stored(clean)
    names = lambda s: sorted(p.relative_to(s.root) for p in s.root.rglob("*") if p.is_file())
    assert names(store) == names(clean)
