"""Show a late correction removing an event, and the old file failing to bring it back."""

import tempfile
from datetime import date, timedelta
from pathlib import Path

from .contract import CSV_COLUMNS
from .replay import daily_run
from .report import Report

FIRST_DAY = date(2025, 1, 1)


def _delivery(day: int, delivery_id: str, revision: int = 1, low_hours: range = range(0)) -> str:
    measured_on = FIRST_DAY + timedelta(days=day)
    rows = [f"{measured_on}T{hour:02d}:00:00Z,{'2.90' if hour in low_hours else '6.50'},26.00,35.00,0.500"
            for hour in range(24)]
    return "\n".join([
        "# station_id: ST-01", f"# measurement_date: {measured_on}", f"# revision: {revision}",
        f"# produced_at: {measured_on + timedelta(days=revision)}T00:05:00Z", f"# delivery_id: {delivery_id}",
        f"# row_count: {len(rows)}", ",".join(CSV_COLUMNS), *rows,
    ]) + "\n"


def demo(data: Path) -> list[tuple[str, Report]]:
    (data / "reference").mkdir(parents=True)
    (data / "reference/stations.csv").write_text(
        "station_id,station_name,zone,depth_m,first_date,last_date\nST-01,Lagoon 1,Lagoon,4,2025-01-01,2025-01-03\n"
    )

    def arrive(day: int, *deliveries: tuple[str, str]) -> Report:
        folder = data / f"landing/arrived={FIRST_DAY + timedelta(days=day)}"
        folder.mkdir(parents=True)
        for name, text in deliveries:
            (folder / f"{name}.csv").write_text(text)
        return daily_run(data)

    original = _delivery(1, "original", low_hours=range(8, 18))
    correction = _delivery(1, "correction", revision=2)
    return [
        ("Three days arrive. The second has ten low hours.",
         arrive(4, ("first", _delivery(0, "first")), ("original", original), ("third", _delivery(2, "third")))),
        ("A late correction says oxygen was normal that day.", arrive(20, ("correction", correction))),
        ("The original file is sent again.", arrive(21, ("original", original))),
    ]


def main() -> None:
    with tempfile.TemporaryDirectory() as temporary:
        for number, (title, result) in enumerate(demo(Path(temporary) / "demo"), 1):
            print(f"\n== {number}. {title}\n{result}")


if __name__ == "__main__":
    main()
