"""Run the pipeline the way a daily job would: one arrival day at a time, with a report after each."""

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Iterator
from datetime import date
from pathlib import Path

from .ingest import ingest
from .report import Report, report
from .store import Store

DBT_PROJECT = Path("dbt")


def daily_run(data: Path, today: date | None = None) -> Report:
    """Ingest whatever is new, update the tables, and report. Uses the real date unless given another."""
    ingest(data / "landing", Store(data / "ingested"))
    dbt_build(data, today=today)
    return report(data, today)


def dbt_build(data: Path, *options: str, today: date | None = None) -> None:
    command = [Path(sys.executable).with_name("dbt"), "build", *options, "--project-dir", DBT_PROJECT,
               "--profiles-dir", DBT_PROJECT, "--target-path", (data / "dbt-target").absolute()]
    env = os.environ | {"REEF_DATA": str(data), "DBT_LOG_PATH": str(data / "dbt-logs"),
                        "REEF_TODAY": str(today or "")}
    done = subprocess.run(command, env=env, capture_output=True, text=True)
    if done.returncode:
        raise RuntimeError(f"dbt build failed:\n{done.stdout}{done.stderr}")


def replay(source: Path, out: Path) -> Iterator[tuple[str, Report]]:
    """Copy one arrival folder at a time from source to out, and run the pipeline after each."""
    shutil.copytree(source / "reference", out / "reference")
    for folder in sorted((source / "landing").glob("arrived=*")):
        shutil.copytree(folder, out / "landing" / folder.name)
        day = folder.name.removeprefix("arrived=")
        yield day, daily_run(out, date.fromisoformat(day))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=Path("data/small"), help="generated data to replay")
    parser.add_argument("--out", type=Path, help="a new folder to keep the result in; the default keeps nothing")
    options = parser.parse_args()
    if options.out and options.out.exists():
        parser.error(f"{options.out} already exists")
    with tempfile.TemporaryDirectory() as temporary:
        for day, result in replay(options.data, options.out or Path(temporary) / "replay"):
            print(f"\n== Files that arrived on {day}\n{result}", flush=True)


if __name__ == "__main__":
    main()
