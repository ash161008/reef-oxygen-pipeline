"""Load new delivery files into the store, one batch at a time."""

import argparse
import hashlib
from collections import Counter
from datetime import UTC, date, datetime
from itertools import batched
from pathlib import Path

import pyarrow as pa

from .contract import CSV_COLUMNS
from .delivery import Delivery, parse_delivery
from .store import Store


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


def ingest(landing: Path, store: Store, batch_size: int = 2000) -> Counter:
    """Load every file not already in the manifest. Returns how many had each status."""
    landing = Path(landing)
    if not landing.is_dir():
        raise FileNotFoundError(f"no landing folder at {landing}")
    counts = Counter()
    with store.lock():
        store.discard_uncommitted()
        manifest = store.read_manifest()
        accepted = Accepted(manifest)
        seen = dict(zip(manifest["path"].to_pylist(), manifest["file_sha256"].to_pylist(), strict=True))
        batch_id = max(store.committed_batches(), default=0)

        # Sorting by path means by arrival date, then by file name.
        new_files = [p for p in sorted(landing.glob("arrived=*/*.csv")) if not _already_loaded(p, landing, seen)]
        for paths in batched(new_files, batch_size, strict=False):
            batch_id += 1
            readings, entries = _process(paths, landing, batch_id, accepted)
            store.write_batch(batch_id, readings, entries)
            counts.update(entry["status"] for entry in entries)
    return counts


def _already_loaded(path: Path, landing: Path, seen: dict[str, str]) -> bool:
    name = path.relative_to(landing).as_posix()
    if name not in seen:
        return False
    if hashlib.sha256(path.read_bytes()).hexdigest() != seen[name]:
        raise RuntimeError(f"{name} changed after it was loaded. Original files must never change.")
    return True


def _process(paths: tuple[Path, ...], landing: Path, batch_id: int, accepted: Accepted) -> tuple[list, list]:
    ingested_at = datetime.now(UTC)
    readings, entries = [], []
    for path in paths:
        raw = path.read_bytes()
        delivery = parse_delivery(raw)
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
                "arrived_on": date.fromisoformat(path.parent.name.removeprefix("arrived=")),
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
    parser.add_argument("--batch-size", type=int, default=2000, help="files per batch")
    options = parser.parse_args()
    if options.batch_size < 1:
        parser.error("--batch-size must be at least 1")
    store = Store(options.store)
    counts = ingest(options.landing, store, options.batch_size)
    print("New files:", dict(sorted(counts.items())) or "none")
    print("Readings stored in total:", f"{store.read_readings().num_rows:,}")


if __name__ == "__main__":
    main()
