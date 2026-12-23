"""The ingested files on disk, and the rule for which of them count.

    readings/month=2025-01/batch-000001.parquet   every accepted revision
    manifest/batch-000001.parquet                 one row per delivery in the batch

A batch writes its readings first and its manifest last. Until that manifest file exists, nothing
from the batch counts, and the next run deletes the leftovers and starts the batch again.
"""

import fcntl
import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .contract import MANIFEST_SCHEMA, READINGS_SCHEMA


class Store:
    def __init__(self, root: Path):
        self.root = Path(root)
        self.readings = self.root / "readings"
        self.manifest = self.root / "manifest"

    @contextmanager
    def lock(self) -> Iterator[None]:
        """Allow one ingest at a time: cleaning up would delete another run's unfinished batch."""
        self.root.mkdir(parents=True, exist_ok=True)
        with open(self.root / ".lock", "w") as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise RuntimeError(f"another ingest is already using {self.root}") from None
            yield

    def committed_batches(self) -> list[int]:
        return sorted(int(path.stem.removeprefix("batch-")) for path in self.manifest.glob("batch-*.parquet"))

    def discard_uncommitted(self) -> int:
        """Delete what an interrupted run left behind. Returns the number of files deleted."""
        committed = {_file_name(batch) for batch in self.committed_batches()}
        leftovers = [
            *self.manifest.glob("*.tmp"),
            *self.readings.glob("month=*/*.tmp"),
            *(p for p in self.readings.glob("month=*/batch-*.parquet") if p.name not in committed),
        ]
        for path in leftovers:
            path.unlink()
        return len(leftovers)

    def write_batch(self, batch_id: int, readings: list[dict], manifest: list[dict]) -> None:
        by_month: dict[str, list[dict]] = {}
        for row in sorted(readings, key=lambda r: (r["station_id"], r["measured_at"], r["revision"])):
            by_month.setdefault(f"{row['measured_at']:%Y-%m}", []).append(row)
        for month, rows in sorted(by_month.items()):
            table = pa.Table.from_pylist(rows, schema=READINGS_SCHEMA)
            _write_atomically(table, self.readings / f"month={month}" / _file_name(batch_id))
        # This line commits the batch.
        table = pa.Table.from_pylist(manifest, schema=MANIFEST_SCHEMA)
        _write_atomically(table, self.manifest / _file_name(batch_id))

    def read_manifest(self) -> pa.Table:
        return _read([self.manifest / _file_name(b) for b in self.committed_batches()], MANIFEST_SCHEMA)

    def read_readings(self) -> pa.Table:
        """Every accepted revision, from committed batches only."""
        paths = [
            path
            for batch in self.committed_batches()
            for path in sorted(self.readings.glob(f"month=*/{_file_name(batch)}"))
        ]
        return _read(paths, READINGS_SCHEMA)


def _file_name(batch_id: int) -> str:
    return f"batch-{batch_id:06d}.parquet"


def _read(paths: list[Path], schema: pa.Schema) -> pa.Table:
    # ParquetFile, because read_table would add a "month" column taken from the folder name.
    tables = [pq.ParquetFile(path).read() for path in paths]
    return pa.concat_tables(tables) if tables else schema.empty_table()


def _write_atomically(table: pa.Table, path: Path) -> None:
    """Write under a temporary name, then rename, so a half-written file never has a real name."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    pq.write_table(table, temporary, compression="zstd")
    _flush_to_disk(temporary)
    os.replace(temporary, path)
    _flush_to_disk(path.parent)


def _flush_to_disk(path: Path) -> None:
    handle = os.open(path, os.O_RDONLY)
    try:
        os.fsync(handle)
    finally:
        os.close(handle)
