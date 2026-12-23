"""Run the real dbt project on a data folder and look at the result."""

import json
import os
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

from reef_pipeline.evaluate import connect

DBT_PROJECT = Path(__file__).parent.parent / "dbt"


@dataclass
class Warehouse:
    data: Path
    succeeded: bool
    failed_tests: set[str]
    log: str

    def query(self, sql: str) -> list[tuple]:
        with connect(self.data) as connection:
            return connection.execute(sql).fetchall()


def build(data: Path, project: Path = DBT_PROJECT, *options: str) -> Warehouse:
    """Run dbt build with any extra options."""
    target = data / "dbt-target"
    # A time zone far from UTC, to show that results do not depend on where this runs.
    env = os.environ | {"REEF_DATA": str(data), "DBT_LOG_PATH": str(data / "dbt-logs"), "TZ": "Australia/Brisbane"}
    dbt = Path(sys.executable).with_name("dbt")
    command = [dbt, "build", "--project-dir", project, "--profiles-dir", project, "--target-path", target, *options]
    done = subprocess.run(command, env=env, capture_output=True, text=True, cwd=data)
    results = json.loads((target / "run_results.json").read_text())["results"]
    failed = {r["unique_id"].split(".")[2] for r in results if r["status"] == "fail"}
    return Warehouse(data, done.returncode == 0, failed, done.stdout)
