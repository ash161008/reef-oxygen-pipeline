"""Draw one detected event as an SVG file, from the finished tables."""

import argparse
from datetime import datetime, timedelta
from pathlib import Path

from .evaluate import connect

WIDTH, HEIGHT = 760, 340
LEFT, RIGHT, TOP, BOTTOM = 48, 740, 84, 296
LOWEST, HIGHEST = 2, 8  # mg/L on the axis
THRESHOLD = 4  # fixed: the chart does not follow low_oxygen_mg_l in dbt/dbt_project.yml
HOURS_AROUND = 24
BLUE, INK, GREY, GRID = "#257de0", "#191919", "#666666", "#e7e7e7"


def draw(data: Path, event_id: str) -> str:
    with connect(data) as warehouse:
        event = warehouse.execute(
            "select station_id, started_at_utc, ended_at_utc, low_hours from fct_oxygen_events where event_id = ?",
            [event_id],
        ).fetchone()
        if event is None or event[2] is None:
            raise ValueError(f"{event_id} is not an event with a known end")
        station, start, end, low_hours = event
        first, last = start - timedelta(hours=HOURS_AROUND), end + timedelta(hours=HOURS_AROUND)
        readings = dict(warehouse.execute(
            """select measured_at_utc, oxygen_mg_l::double from fct_environment_hourly
            where station_id = ? and measured_at_utc between ? and ? and oxygen_mg_l is not null""",
            [station, first, last],
        ).fetchall())

    def x(when: datetime) -> float:
        return LEFT + (RIGHT - LEFT) * ((when - first) / (last - first))

    def y(oxygen: float) -> float:
        return BOTTOM - (BOTTOM - TOP) * (oxygen - LOWEST) / (HIGHEST - LOWEST)

    def text(left: float, top: float, words: str, color: str = GREY, size: int = 12, more: str = "") -> str:
        return f'<text x="{left:.1f}" y="{top:.1f}" fill="{color}" font-size="{size}" {more}>{words}</text>'

    def line(x1: float, y1: float, x2: float, y2: float, color: str, more: str = "") -> str:
        return f'<line x1="{x1:.1f}" y1="{y1:.1f}" x2="{x2:.1f}" y2="{y2:.1f}" stroke="{color}" {more}/>'

    title = f"Low-oxygen event at {station}, {start:%-d %B %Y}"
    hours = int((end - start) / timedelta(hours=1))
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {HEIGHT}" role="img"'
        ' font-family="system-ui, -apple-system, Segoe UI, Helvetica, Arial, sans-serif">',
        f"<title>{title}: {hours} hours, {low_hours} of them read below {THRESHOLD} mg/L</title>",
        f'<rect width="{WIDTH}" height="{HEIGHT}" fill="#ffffff"/>',
        text(16, 28, title, INK, 16, 'font-weight="600"'),
        text(16, 48, "Hourly oxygen in mg/L, simulated data. The shaded hours are the event as detected."),
        f'<rect x="{x(start):.1f}" y="{TOP}" width="{x(end) - x(start):.1f}" height="{BOTTOM - TOP}"'
        f' fill="{BLUE}" fill-opacity="0.1"/>',
        text((x(start) + x(end)) / 2, TOP - 8, f"{start:%H:%M} to {end:%H:%M}, {hours} hours", INK, 12,
             'text-anchor="middle"'),
    ]
    for oxygen in range(LOWEST, HIGHEST + 1, 2):
        if oxygen != THRESHOLD:
            parts.append(line(LEFT, y(oxygen), RIGHT, y(oxygen), GRID))
        parts.append(text(LEFT - 10, y(oxygen) + 4, str(oxygen), more='text-anchor="end"'))
    parts.append(line(LEFT, y(THRESHOLD), RIGHT, y(THRESHOLD), GREY, 'stroke-width="1.5" stroke-dasharray="6 4"'))
    parts.append(text(LEFT + 4, y(THRESHOLD) + 16, f"Threshold, {THRESHOLD} mg/L"))

    tick = first.replace(hour=0) + timedelta(days=1)
    while tick <= last:
        parts.append(line(x(tick), BOTTOM, x(tick), BOTTOM + 5, "#c2c2c2"))
        parts.append(text(x(tick), BOTTOM + 20, f"{tick:%-d %b} 00:00", more='text-anchor="middle"'))
        tick += timedelta(hours=12)
        if tick <= last:
            parts.append(text(x(tick), BOTTOM + 20, f"{tick:%H:%M}", more='text-anchor="middle"'))
        tick += timedelta(hours=12)

    path, joined = [], False
    for hour in range(int((last - first) / timedelta(hours=1)) + 1):
        when = first + timedelta(hours=hour)
        if when in readings:
            path.append(f"{'L' if joined else 'M'}{x(when):.1f} {y(readings[when]):.1f}")
        joined = when in readings  # a missing hour leaves a gap
    parts.append(f'<path d="{" ".join(path)}" fill="none" stroke="{BLUE}" stroke-width="2"'
                 ' stroke-linejoin="round" stroke-linecap="round"/>')
    return "\n".join([*parts, "</svg>"]) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=Path("data/hard"))
    parser.add_argument("--event", required=True, help="an event_id from fct_oxygen_events")
    parser.add_argument("--out", type=Path, required=True)
    options = parser.parse_args()
    options.out.write_text(draw(options.data, options.event))


if __name__ == "__main__":
    main()
