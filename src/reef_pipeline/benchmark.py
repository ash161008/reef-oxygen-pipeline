"""Time one ordinary day's update against a full rebuild, on the full dataset.

Both start from the same tables, with one new day of files ingested. They take turns, so that a slow
moment on the computer affects both.
"""

import json
import shutil
import statistics
import tempfile
import time
from pathlib import Path

from .generate import SIZES, generate
from .ingest import ingest
from .replay import dbt_build
from .store import Store

NEW_DAY = "2025-06-20"
ROUNDS = 7
INCREMENTAL_TABLES = ("fct_environment_hourly", "fct_environment_daily")


def main() -> None:
    with tempfile.TemporaryDirectory() as temporary:
        source, data = Path(temporary) / "source", Path(temporary) / "data"
        generate(SIZES["full"], source)
        shutil.copytree(source / "reference", data / "reference")
        for folder in sorted((source / "landing").iterdir()):
            if folder.name < f"arrived={NEW_DAY}":
                shutil.copytree(folder, data / "landing" / folder.name)
        ingest(data / "landing", Store(data / "ingested"))
        dbt_build(data)
        shutil.copy(data / "warehouse.duckdb", data / "before.duckdb")

        shutil.copytree(source / f"landing/arrived={NEW_DAY}", data / f"landing/arrived={NEW_DAY}")
        files = sum(ingest(data / "landing", Store(data / "ingested")).values())

        ways = {"incremental": (), "full rebuild": ("--full-refresh",)}
        command: dict[str, list[float]] = {way: [] for way in ways}
        tables: dict[str, list[float]] = {way: [] for way in ways}
        for _ in range(ROUNDS):
            for way, options in ways.items():
                shutil.copy(data / "before.duckdb", data / "warehouse.duckdb")
                started = time.perf_counter()
                dbt_build(data, *options)
                command[way].append(time.perf_counter() - started)
                results = json.loads((data / "dbt-target/run_results.json").read_text())["results"]
                tables[way].append(sum(
                    r["execution_time"] for r in results if r["unique_id"].split(".")[-1] in INCREMENTAL_TABLES
                ))

    print(f"{files} new files that arrived on {NEW_DAY}, {ROUNDS} rounds. Median seconds (fastest to slowest):")
    for name, times in (("the whole dbt build", command), ("the hourly and daily tables only", tables)):
        for way in ways:
            print(f"  {name}, {way}: {statistics.median(times[way]):.2f}"
                  f" ({min(times[way]):.2f} to {max(times[way]):.2f})")


if __name__ == "__main__":
    main()
