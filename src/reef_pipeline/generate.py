"""Make synthetic delivery files, plus an answer key for checking the pipeline.

    landing/arrived=2025-01-02/D000001.csv   what the pipeline sees
    reference/stations.csv                   the stations that should be reporting
    truth/planted_events.csv                 low-oxygen events and short dips, before any faults
    truth/injected_faults.csv                every deliberate fault and the status it should get
    truth/expected_accepted_readings.csv     every reading that should end up stored

The answer key is written down as things are planted. Nothing here detects events or calls the
ingest code, so the two sides can be checked against each other.
"""

import argparse
import csv
import math
import random
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from .contract import CSV_COLUMNS, MEASUREMENTS

# Share of station-days given each fault. Each fault appears at least once, even in a small run.
FAULT_RATES = {
    "late": 0.02,
    "missing_hours": 0.03,
    "failed_sensor": 0.02,
    "missing_file": 0.01,
    "duplicate_same_file": 0.01,
    "duplicate_new_id": 0.01,
    "correction": 0.02,
    "older_revision_last": 0.01,
    "bad_correction": 0.01,
    "conflicting_revision": 0.005,
    "withdrawal": 0.005,
}
ZONES = {"Lagoon": (2, 6), "Reef crest": (4, 10), "Outer slope": (12, 25)}  # depth range in metres
BAD_CORRECTIONS = ("not a number", "out of range", "too many decimals", "repeated hour")

Row = tuple[int, tuple[str, ...]]  # hour of day, then one text value per measurement


@dataclass(frozen=True)
class Config:
    stations: int = 60
    days: int = 180
    seed: int = 42
    start: date = date(2025, 1, 1)
    events_per_station: int = 4
    dips_per_station: int = 6
    event_hours: tuple[int, int] = (8, 30)  # shortest and longest
    dip_hours: tuple[int, int] = (1, 5)
    near_threshold: bool = False  # True puts oxygen close to 4 mg/L; see _oxygen_near_threshold
    oxygen_noise: float = 0.25  # sensor noise in mg/L, used only near the threshold


SIZES = {
    "full": Config(),
    "small": Config(stations=4, days=14, events_per_station=2, dips_per_station=3),
    "hard": Config(stations=30, days=90, events_per_station=6, dips_per_station=6,
                   event_hours=(6, 18), dip_hours=(3, 5), near_threshold=True),
}


@dataclass(frozen=True)
class Planted:
    station_id: str
    kind: str  # an "event" lasts at least six hours, a "short_dip" less
    first_low: int  # hours since the start of the simulation
    hours: int
    ongoing_at_end: bool = False


@dataclass
class Simulation:
    config: Config
    readings: dict[str, list[tuple[str, ...]]] = field(default_factory=dict)  # one entry per hour
    planted: list[Planted] = field(default_factory=list)


def simulate(config: Config) -> Simulation:
    """Complete, fault-free readings for every station and hour."""
    result = Simulation(config)
    for number in range(1, config.stations + 1):
        station = f"ST-{number:02d}"
        # A separate random stream per station keeps one station's data independent of the others.
        rng = random.Random(f"{config.seed}/{station}")
        planted = _plant(config, station, rng, event_at_end=number == 1)
        low_hours = {h for p in planted for h in range(p.first_low, p.first_low + p.hours)}
        result.planted.extend(planted)
        readings = _station_readings(config.days * 24, low_hours, rng)
        if config.near_threshold:
            oxygen = _oxygen_near_threshold(config, station, planted)
            readings = [(value, *others) for value, (_, *others) in zip(oxygen, readings, strict=True)]
        result.readings[station] = readings
    return result


def _plant(config: Config, station: str, rng: random.Random, event_at_end: bool) -> list[Planted]:
    """Give each event or dip its own slot of time, so they never touch each other."""
    kinds = ["event"] * config.events_per_station + ["short_dip"] * config.dips_per_station
    if not kinds:
        return []
    total = config.days * 24
    slot = total // len(kinds)
    if slot < 60:
        raise ValueError("too many events and dips for this number of days")
    rng.shuffle(kinds)
    if event_at_end and "event" in kinds:  # one station finishes in the middle of an event
        kinds.remove("event")
        kinds.append("event")

    planted = []
    for index, kind in enumerate(kinds):
        hours = rng.randint(*(config.event_hours if kind == "event" else config.dip_hours))
        if event_at_end and kind == "event" and index == len(kinds) - 1:
            planted.append(Planted(station, kind, total - hours, hours, ongoing_at_end=True))
        else:
            # At least 12 normal hours on each side.
            first = rng.randint(index * slot + 12, (index + 1) * slot - 12 - hours)
            planted.append(Planted(station, kind, first, hours))
    return planted


def _station_readings(total_hours: int, low_hours: set[int], rng: random.Random) -> list[tuple[str, ...]]:
    usual_oxygen = rng.uniform(6.2, 7.0)
    usual_salinity = rng.uniform(34.5, 35.5)
    usual_nitrate = rng.uniform(0.4, 0.8)
    readings = []
    for hour in range(total_hours):
        daily_cycle = math.sin(2 * math.pi * (hour % 24 - 9) / 24)  # highest at 15:00, lowest at 03:00
        if hour in low_hours:
            oxygen = min(3.8, max(1.0, 2.8 + 0.3 * daily_cycle + rng.gauss(0, 0.2)))
        else:
            oxygen = max(4.5, usual_oxygen + daily_cycle + rng.gauss(0, 0.15))
        season = math.cos(2 * math.pi * (hour / 24 - 30) / 365)
        values = (
            oxygen,
            26 + 2 * season + 0.4 * daily_cycle + rng.gauss(0, 0.1),
            usual_salinity + rng.gauss(0, 0.1),
            max(0.0, usual_nitrate + rng.gauss(0, 0.05)),
        )
        readings.append(tuple(f"{v:.{m.decimals}f}" for v, m in zip(values, MEASUREMENTS, strict=True)))
    return readings


def _oxygen_near_threshold(config: Config, station: str, planted: list[Planted]) -> list[str]:
    """Hourly oxygen as a noisy sensor would report it.

    The true value is below 4 mg/L exactly in the planted hours, where it is 2.9 to 3.9. In the three
    hours before and after, it is at most 4.1, 4.2 and 4.3, nearest first. Otherwise it is at least
    4.2. Noise then pushes some readings to the wrong side.
    """
    rng = random.Random(f"{config.seed}/{station}/near-threshold")
    usual = rng.uniform(5.2, 6.4)
    depth, edge = {}, {}
    for p in planted:
        for distance in (3, 2, 1):
            edge[p.first_low - distance] = edge[p.first_low + p.hours - 1 + distance] = 4 + distance / 10
        level = rng.uniform(3.1, 3.7)
        depth.update(dict.fromkeys(range(p.first_low, p.first_low + p.hours), level))
    readings = []
    for hour in range(config.days * 24):
        daily_cycle = math.sin(2 * math.pi * (hour % 24 - 9) / 24)
        if hour in depth:
            true_value = depth[hour] + 0.2 * daily_cycle
        else:
            true_value = min(usual + daily_cycle, edge.get(hour, math.inf))
        readings.append(f"{true_value + rng.gauss(0, config.oxygen_noise):.2f}")
    return readings


class _Deliveries:
    """Writes delivery files, and the answer key for each one."""

    def __init__(self, landing: Path, config: Config):
        self.landing = landing
        self.config = config
        self.sent = 0
        self.expected: list[tuple] = []
        self.faults: list[tuple] = []

    def send(self, station: str, day: int, rows: list[Row], *, revision: int = 1, arrives: int = 1,
             produced: int = 1, status: str = "accepted", fault: str = "", detail: str = "") -> Path:
        """`arrives` and `produced` count days after the measurement day."""
        self.sent += 1
        delivery_id = f"D{self.sent:06d}"
        measured_on = self.config.start + timedelta(days=day)
        lines = [
            f"# station_id: {station}",
            f"# measurement_date: {measured_on}",
            f"# revision: {revision}",
            f"# produced_at: {measured_on + timedelta(days=produced)}T00:05:00Z",
            f"# delivery_id: {delivery_id}",
            f"# row_count: {len(rows)}",
            ",".join(CSV_COLUMNS),
            *(",".join((f"{measured_on}T{hour:02d}:00:00Z", *values)) for hour, values in rows),
        ]
        path = self._write(delivery_id, measured_on + timedelta(days=arrives), "\n".join(lines) + "\n")
        if status == "accepted":
            self.expected.extend(
                (station, f"{measured_on}T{hour:02d}:00:00Z", *values, revision, delivery_id)
                for hour, values in rows
            )
        if fault:
            self.record_fault(fault, station, day, revision, delivery_id, path, status, detail)
        return path

    def resend(self, original: Path, station: str, day: int, arrives: int) -> None:
        """Deliver exactly the same file again."""
        arrived_on = self.config.start + timedelta(days=day + arrives)
        path = self._write(original.stem, arrived_on, original.read_text())
        self.record_fault("duplicate_same_file", station, day, 1, original.stem, path, "duplicate", "")

    def record_fault(self, fault: str, station: str, day: int, revision: int | str, delivery_id: str,
                     path: Path | None, status: str, detail: str) -> None:
        self.faults.append(
            (fault, station, self.config.start + timedelta(days=day), revision, delivery_id,
             path.relative_to(self.landing).as_posix() if path else "", status, detail)
        )

    def _write(self, delivery_id: str, arrived_on: date, text: str) -> Path:
        path = self.landing / f"arrived={arrived_on}" / f"{delivery_id}.csv"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, newline="\n")
        return path


def generate(config: Config, out: Path) -> None:
    out = Path(out)
    landing, reference, truth = out / "landing", out / "reference", out / "truth"
    if landing.exists() or reference.exists() or truth.exists():
        raise FileExistsError(f"{out} already holds generated data. Delete it or choose another folder.")
    truth.mkdir(parents=True)
    reference.mkdir()

    simulation = simulate(config)
    rng = random.Random(f"{config.seed}/faults")
    faults = _choose_faults(simulation, rng)
    deliveries = _Deliveries(landing, config)
    for station, readings in simulation.readings.items():
        for day in range(config.days):
            rows = [(hour, readings[day * 24 + hour]) for hour in range(24)]
            _deliver_day(deliveries, station, day, rows, faults.get((station, day)), rng)

    _write_csv(
        reference / "stations.csv",
        ("station_id", "station_name", "zone", "depth_m", "first_date", "last_date"),
        _station_list(config),
    )
    _write_csv(
        truth / "planted_events.csv",
        ("station_id", "kind", "start_utc", "first_normal_hour_utc", "hours"),
        [
            (p.station_id, p.kind, _hour(config, p.first_low),
             "" if p.ongoing_at_end else _hour(config, p.first_low + p.hours), p.hours)
            for p in simulation.planted
        ],
    )
    _write_csv(
        truth / "injected_faults.csv",
        ("fault", "station_id", "measurement_date", "revision", "delivery_id", "path",
         "expected_status", "detail"),
        deliveries.faults,
    )
    _write_csv(
        truth / "expected_accepted_readings.csv",
        ("station_id", *CSV_COLUMNS, "revision", "delivery_id"),
        deliveries.expected,
    )


def _station_list(config: Config) -> list[tuple]:
    rng = random.Random(f"{config.seed}/stations")
    last_date = config.start + timedelta(days=config.days - 1)
    rows = []
    for number in range(1, config.stations + 1):
        zone = list(ZONES)[(number - 1) % len(ZONES)]
        name = f"{zone} {(number - 1) // len(ZONES) + 1}"
        rows.append((f"ST-{number:02d}", name, zone, rng.randint(*ZONES[zone]), config.start, last_date))
    return rows


def _choose_faults(simulation: Simulation, rng: random.Random) -> dict[tuple[str, int], str]:
    """At most one fault per station-day, so the expected result is never in doubt."""
    days = [(station, day) for station in simulation.readings for day in range(simulation.config.days)]
    rng.shuffle(days)
    chosen = {}
    for fault, rate in FAULT_RATES.items():
        for _ in range(max(1, round(rate * simulation.config.stations * simulation.config.days))):
            if not days:
                raise ValueError("too few station-days to include every fault")
            chosen[days.pop()] = fault
    return chosen


def _deliver_day(out: _Deliveries, station: str, day: int, rows: list[Row], fault: str | None,
                 rng: random.Random) -> None:
    wait = rng.randint(3, 40)  # days until a late or follow-up file arrives
    follow_up = {"arrives": wait, "produced": wait, "fault": fault}

    if fault is None:
        out.send(station, day, rows)
    elif fault == "late":
        out.send(station, day, rows, arrives=wait, fault=fault, detail=f"arrived {wait} days after the measurement day")
    elif fault == "missing_hours":
        missing = set(rng.sample(range(24), rng.randint(1, 6)))
        out.send(station, day, [row for row in rows if row[0] not in missing], fault=fault,
                 detail="hours " + " ".join(str(hour) for hour in sorted(missing)))
    elif fault == "failed_sensor":
        index = rng.randrange(len(MEASUREMENTS))
        first = rng.randint(0, 16)
        failed = range(first, first + rng.randint(2, 8))
        out.send(station, day, [(h, _with(v, index, "") if h in failed else v) for h, v in rows], fault=fault,
                 detail=f"{MEASUREMENTS[index].column}, hours {failed[0]} to {failed[-1]}")
    elif fault == "missing_file":
        out.record_fault(fault, station, day, "", "", None, "", "never sent")
    elif fault == "duplicate_same_file":
        original = out.send(station, day, rows)
        out.resend(original, station, day, arrives=wait)
    elif fault == "duplicate_new_id":
        out.send(station, day, rows)
        out.send(station, day, rows, status="duplicate", **follow_up)
    elif fault == "correction":
        out.send(station, day, rows)
        out.send(station, day, _warmer(rows), revision=2, detail="temperature +0.30", **follow_up)
    elif fault == "older_revision_last":
        out.send(station, day, _warmer(rows), revision=2)
        out.send(station, day, rows, arrives=wait, fault=fault, detail="revision 2 arrived first")
    elif fault == "bad_correction":
        kind = BAD_CORRECTIONS[sum(f[0] == fault for f in out.faults) % len(BAD_CORRECTIONS)]
        out.send(station, day, rows)
        out.send(station, day, _spoil(_warmer(rows), kind), revision=2, status="rejected", detail=kind, **follow_up)
    elif fault == "conflicting_revision":
        out.send(station, day, rows)
        out.send(station, day, _warmer(rows), status="rejected", detail="temperature +0.30", **follow_up)
    elif fault == "withdrawal":
        out.send(station, day, rows)
        out.send(station, day, [], revision=2, **follow_up)
    else:
        raise ValueError(f"unknown fault: {fault}")


def _with(values: tuple[str, ...], index: int, new: str) -> tuple[str, ...]:
    return (*values[:index], new, *values[index + 1 :])


def _warmer(rows: list[Row]) -> list[Row]:
    """A correction that leaves oxygen alone, so the planted events stay true."""
    return [(hour, _with(values, 1, str(Decimal(values[1]) + Decimal("0.30")))) for hour, values in rows]


def _spoil(rows: list[Row], kind: str) -> list[Row]:
    if kind == "repeated hour":
        return [*rows, rows[-1]]
    bad = {"not a number": "ERR", "out of range": "99.99", "too many decimals": "6.123"}[kind]
    hour, values = rows[12]
    return [*rows[:12], (hour, _with(values, 0, bad)), *rows[13:]]


def _hour(config: Config, hours: int) -> str:
    start = datetime(config.start.year, config.start.month, config.start.day, tzinfo=UTC)
    return f"{start + timedelta(hours=hours):%Y-%m-%dT%H:%M:%SZ}"


def _write_csv(path: Path, header: tuple[str, ...], rows: list[tuple]) -> None:
    with open(path, "w", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Make synthetic delivery files and an answer key.")
    parser.add_argument("--size", choices=SIZES, default="small")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out", type=Path, default=Path("data"))
    options = parser.parse_args()
    config = replace(SIZES[options.size], seed=options.seed)
    generate(config, options.out)
    print(f"{config.stations} stations x {config.days} days x 24 hours = "
          f"{config.stations * config.days * 24:,} station-hours before faults, written to {options.out}")


if __name__ == "__main__":
    main()
