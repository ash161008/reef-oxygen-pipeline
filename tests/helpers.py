"""Build small delivery files by hand."""

from pathlib import Path

from reef_pipeline.contract import CSV_COLUMNS

GOOD = ("6.50", "26.00", "35.00", "0.500")


def delivery_text(day="2025-01-01", revision=1, delivery_id="D1", hours=range(24), values=GOOD, station="ST-01"):
    hours = list(hours)
    lines = [
        f"# station_id: {station}",
        f"# measurement_date: {day}",
        f"# revision: {revision}",
        "# produced_at: 2025-02-01T00:05:00Z",
        f"# delivery_id: {delivery_id}",
        f"# row_count: {len(hours)}",
        ",".join(CSV_COLUMNS),
        *(",".join((f"{day}T{hour:02d}:00:00Z", *values)) for hour in hours),
    ]
    return "\n".join(lines) + "\n"


def land(landing: Path, arrived: str, name: str, text: str) -> Path:
    path = landing / f"arrived={arrived}" / f"{name}.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, newline="\n")
    return path
