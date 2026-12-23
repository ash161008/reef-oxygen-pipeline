"""Load new delivery files into the store, one batch at a time."""

import argparse
import csv
import hashlib
import re
import sys
from collections import Counter
from datetime import UTC, date, datetime
from itertools import batched
from pathlib import Path

import pyarrow as pa

from .contract import CSV_COLUMNS
from .delivery import Delivery, parse_delivery
from .store import Store

ARRIVAL_FOLDER = re.compile(r"arrived=([0-9]{4}-[0-9]{2}-[0-9]{2})")

Stations = dict[str, tuple[date, date]]  # the first and last date of each station


class Accepted:
    """The revisions accepted so far, used to decide what happens to the next delivery."""

    def __init__(self, manifest: pa.Table):
        self.revisions: dict[tuple[str, date], dict[int, str]] = {}
        self.delivery_ids: set[str] = set()
        for row in manifest.to_pylist():
            if row["status"] == "accepted":
                self._add(row["station_id"], row["measurement_date"], row["revision"],
                          row["readings_sha256"], row["delivery_id"])

    def judge(self, delivery: Delivery) -> tuple[str, str | None, bool]:
        """Return (status, reason, newest_when_loaded), and remember the delivery if accepted."""
        if delivery.error:
            return "rejected", delivery.error, False
        known = self.revisions.get((delivery.station_id, delivery.measurement_date), {})
        if delivery.revision in known:
            if known[delivery.revision] == delivery.readings_sha256:
                return "duplicate", "same revision and readings already accepted", False
            return "rejected", "same revision already accepted with different readings", False
        if delivery.delivery_id in self.delivery_ids:
            return "rejected", "delivery ID already used by another accepted file", False
        newest = delivery.revision > max(known, default=0)
        self._add(delivery.station_id, delivery.measurement_date, delivery.revision,
                  delivery.readings_sha256, delivery.delivery_id)
        return "accepted", None, newest

    def _add(self, station: str, day: date, revision: int, readings_hash: str, delivery_id: str) -> None:
        self.revisions.setdefault((station, day), {})[revision] = readings_hash
        self.delivery_ids.add(delivery_id)


def ingest(landing: Path, store: Store, batch_size: int = 2000, station_list: Path | None = None) -> Counter:
    """Load every file not already in the manifest. Returns how many had each status.

    The station list is reference/stations.csv next to the landing folder, unless another is given.
    """
    landing = Path(landing)
    if not landing.is_dir():
        raise FileNotFoundError(f"no landing folder at {landing}")
    stations = read_stations(station_list or landing.parent / "reference/stations.csv")
    files, ignored = find_deliveries(landing)
    if ignored:
        shown = ", ".join(ignored[:5]) + (", ..." if len(ignored) > 5 else "")
        print(f"Warning: ignoring {len(ignored)} item(s) that are not delivery files: {shown}", file=sys.stderr)
    counts = Counter()
    with store.lock():
        store.discard_uncommitted()
        manifest = store.read_manifest()
        accepted = Accepted(manifest)
        seen = dict(zip(manifest["path"].to_pylist(), manifest["file_sha256"].to_pylist(), strict=True))
        batch_id = max(store.committed_batches(), default=0)

        new_files = [path for path in files if not _already_loaded(path, landing, seen)]
        for paths in batched(new_files, batch_size, strict=False):
            batch_id += 1
            readings, entries = _process(paths, landing, batch_id, accepted, stations)
            store.write_batch(batch_id, readings, entries)
            counts.update(entry["status"] for entry in entries)
    return counts


def read_stations(path: Path) -> Stations:
    if not path.is_file():
        raise FileNotFoundError(f"no station list at {path}. Nothing was loaded.")
    stations: Stations = {}
    with open(path, newline="") as handle:
        for row in csv.DictReader(handle):
            try:
                station, dates = row["station_id"], (row["first_date"], row["last_date"])
                first, last = (date.fromisoformat(value) for value in dates)
            except (KeyError, TypeError, ValueError):
                raise ValueError(f"cannot read this line of {path}: {row}. Nothing was loaded.") from None
            if station in stations:
                raise ValueError(f"{station} is in {path} twice. Nothing was loaded.")
            stations[station] = first, last
    return stations


def _misplaced(delivery: Delivery, arrived_on: date, now: date, stations: Stations) -> str | None:
    """Why a valid file cannot belong to any day the pipeline expects, or None if it can."""
    if delivery.station_id not in stations:
        return f"station is not on the station list: {delivery.station_id}"
    first, last = stations[delivery.station_id]
    if not first <= delivery.measurement_date <= last:
        return f"{delivery.measurement_date} is outside the dates of {delivery.station_id}: {first} to {last}"
    # The clock is checked too, because the folder may be named after a day that is still to come.
    if delivery.measurement_date >= min(arrived_on, now):
        return f"{delivery.measurement_date} had not finished when the file arrived"
    return None


def find_deliveries(landing: Path) -> tuple[list[Path], list[str]]:
    """Return the delivery files in loading order, and the names of everything else."""
    files, ignored = [], []
    # Sorting by path means by arrival date, then by file name.
    for item in sorted(landing.iterdir()):
        if not item.is_dir():
            ignored.append(item.name)
            continue
        _arrival_date(item)  # stops here if the folder is badly named
        for path in sorted(item.iterdir()):
            if path.suffix == ".csv" and path.is_file():
                files.append(path)
            else:
                ignored.append(path.relative_to(landing).as_posix())
    return files, ignored


def _arrival_date(folder: Path) -> date:
    match = ARRIVAL_FOLDER.fullmatch(folder.name)
    try:
        return date.fromisoformat(match[1])
    except (TypeError, ValueError):  # the name does not match, or the date is impossible
        raise ValueError(
            f"badly named arrival folder: {folder}. Expected a name like arrived=2025-01-31. Nothing was loaded."
        ) from None


def _already_loaded(path: Path, landing: Path, seen: dict[str, str]) -> bool:
    name = path.relative_to(landing).as_posix()
    if name not in seen:
        return False
    if hashlib.sha256(path.read_bytes()).hexdigest() != seen[name]:
        raise RuntimeError(
            f"{name} changed after it was loaded. Original files must never change. Nothing was loaded. "
            f"The original had SHA-256 {seen[name]}. See 'If a loaded file changes' in docs/data-contract.md."
        )
    return True


def _process(paths: tuple[Path, ...], landing: Path, batch_id: int, accepted: Accepted,
             stations: Stations) -> tuple[list, list]:
    ingested_at = datetime.now(UTC)
    readings, entries = [], []
    for path in paths:
        raw = path.read_bytes()
        delivery = parse_delivery(raw)
        arrived_on = _arrival_date(path.parent)
        if not delivery.error:
            delivery.error = _misplaced(delivery, arrived_on, ingested_at.date(), stations)
        status, reason, newest = accepted.judge(delivery)
        rows = delivery.rows if status == "accepted" else []
        readings.extend(
            {
                "station_id": delivery.station_id,
                **dict(zip(CSV_COLUMNS, row, strict=True)),
                "revision": delivery.revision,
                "delivery_id": delivery.delivery_id,
            }
            for row in rows
        )
        entries.append(
            {
                "batch_id": batch_id,
                "path": path.relative_to(landing).as_posix(),
                "file_sha256": hashlib.sha256(raw).hexdigest(),
                "status": status,
                "reason": reason,
                "station_id": delivery.station_id,
                "measurement_date": delivery.measurement_date,
                "revision": delivery.revision,
                "delivery_id": delivery.delivery_id,
                "readings_sha256": delivery.readings_sha256,
                "produced_at": delivery.produced_at,
                "arrived_on": arrived_on,
                "ingested_at": ingested_at,
                "rows_in_file": delivery.rows_in_file,
                "rows_stored": len(rows),
                "newest_when_loaded": newest,
            }
        )
    return readings, entries


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--landing", type=Path, default=Path("data/landing"))
    parser.add_argument("--store", type=Path, default=Path("data/ingested"))
    parser.add_argument("--stations", type=Path, help="default: reference/stations.csv next to the landing folder")
    parser.add_argument("--batch-size", type=int, default=2000, help="files per batch")
    options = parser.parse_args()
    if options.batch_size < 1:
        parser.error("--batch-size must be at least 1")
    store = Store(options.store)
    counts = ingest(options.landing, store, options.batch_size, options.stations)
    print("New files:", dict(sorted(counts.items())) or "none")
    print("Readings stored in total:", f"{store.read_readings().num_rows:,}")


if __name__ == "__main__":
    main()
