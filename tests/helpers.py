"""Build small delivery files by hand."""

from pathlib import Path

from reef_pipeline.contract import CSV_COLUMNS

GOOD = ("6.50", "26.00", "35.00", "0.500")


def delivery_text(day="2025-01-01", revision=1, delivery_id="D1", hours=range(24), values=GOOD, station="ST-01"):
    """`values` is one set of values for every hour, or a dict of hour to values."""
    rows = list(values.items()) if isinstance(values, dict) else [(hour, values) for hour in hours]
    lines = [
        f"# station_id: {station}",
        f"# measurement_date: {day}",
        f"# revision: {revision}",
        "# produced_at: 2025-02-01T00:05:00Z",
        f"# delivery_id: {delivery_id}",
        f"# row_count: {len(rows)}",
        ",".join(CSV_COLUMNS),
        *(",".join((f"{day}T{hour:02d}:00:00Z", *row)) for hour, row in rows),
    ]
    return "\n".join(lines) + "\n"


def write_stations(data: Path, *stations: str, first="2025-01-01", last="2025-12-31") -> None:
    """The station list, next to the landing folder. The same dates for every station."""
    path = data / "reference/stations.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = [f"{station},Test {station},Lagoon,5,{first},{last}" for station in stations]
    path.write_text("\n".join(["station_id,station_name,zone,depth_m,first_date,last_date", *rows]) + "\n")


def land(landing: Path, arrived: str, name: str, text: str) -> Path:
    path = landing / f"arrived={arrived}" / f"{name}.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, newline="\n")
    return path
