"""Read one delivery file and check it against the contract."""

import hashlib
import re
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal

from .contract import CSV_COLUMNS, MEASUREMENTS, METADATA_KEYS

NUMBER = re.compile(r"-?[0-9]+(\.[0-9]+)?")
PATTERNS = {
    "station_id": re.compile(r"ST-[0-9]{2}"),
    "measurement_date": re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}"),
    "revision": re.compile(r"[1-9][0-9]{0,8}"),
    "produced_at": re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z"),
    "delivery_id": re.compile(r"[A-Za-z0-9-]{1,64}"),
    "row_count": re.compile(r"[0-9]{1,4}"),
}
ON_THE_HOUR = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:00:00Z")


class InvalidDelivery(Exception):
    """The file breaks the contract. The message says how."""


@dataclass
class Delivery:
    station_id: str | None = None
    measurement_date: date | None = None
    revision: int | None = None
    produced_at: datetime | None = None
    delivery_id: str | None = None
    row_count: int | None = None  # rows the sender says the file has
    rows_in_file: int | None = None  # rows actually found
    # One (measured_at, oxygen, temperature, salinity, nitrate) tuple per hour, in time order.
    rows: list[tuple] = field(default_factory=list)
    readings_sha256: str | None = None
    error: str | None = None


def parse_delivery(raw: bytes) -> Delivery:
    """Never raises for a bad file: `error` is set, and whatever metadata was readable is kept."""
    delivery = Delivery()
    try:
        _parse(raw, delivery)
    except InvalidDelivery as problem:
        delivery.error = str(problem)
        delivery.rows = []
    return delivery


def _parse(raw: bytes, delivery: Delivery) -> None:
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise InvalidDelivery("not UTF-8 text") from None
    *lines, unfinished = text.replace("\r\n", "\n").split("\n")
    metadata_lines = 0
    while metadata_lines < len(lines) and lines[metadata_lines].startswith("#"):
        metadata_lines += 1

    # Together with row_count, this catches a file cut off at any point. Complete metadata lines are
    # still read, so the manifest can say which station and day the file was for.
    if unfinished or not lines:
        with suppress(InvalidDelivery):
            _read_metadata(lines[:metadata_lines], delivery)
        raise InvalidDelivery("last line is incomplete")
    _read_metadata(lines[:metadata_lines], delivery)

    body = lines[metadata_lines:]
    if not body or body[0] != ",".join(CSV_COLUMNS):
        raise InvalidDelivery("missing or unexpected column header")
    delivery.rows_in_file = len(body) - 1
    if delivery.rows_in_file != delivery.row_count:
        raise InvalidDelivery(f"row_count is {delivery.row_count} but the file has {delivery.rows_in_file} rows")

    rows = {}
    for number, line in enumerate(body[1:], start=metadata_lines + 2):
        row = _read_row(line, number, delivery.measurement_date)
        if row[0] in rows:
            raise InvalidDelivery(f"line {number}: hour appears twice")
        rows[row[0]] = row
    delivery.rows = [rows[hour] for hour in sorted(rows)]
    delivery.readings_sha256 = _hash_readings(delivery.rows)


def _read_metadata(lines: list[str], delivery: Delivery) -> None:
    """Keep every value that can be read, then report the first problem."""
    problems = []
    found, repeated = {}, set()
    for line in lines:
        key, separator, value = line[1:].partition(":")
        key, value = key.strip(), value.strip()
        if not separator or key not in METADATA_KEYS:
            problems.append(f"unexpected metadata line: {line[:80]}")
        elif key in found:
            problems.append(f"metadata repeated: {key}")
            repeated.add(key)  # there is no telling which value is right
        else:
            found[key] = value

    readers = {
        "station_id": str,
        "measurement_date": date.fromisoformat,
        "revision": int,
        "produced_at": _utc,
        "delivery_id": str,
        "row_count": int,
    }
    for key in METADATA_KEYS:
        if key not in found:
            problems.append(f"metadata missing: {key}")
        elif key not in repeated:
            try:
                if not PATTERNS[key].fullmatch(found[key]):
                    raise ValueError
                setattr(delivery, key, readers[key](found[key]))
            except ValueError:
                problems.append(f"invalid {key}: {found[key][:80]}")
    if problems:
        raise InvalidDelivery(problems[0])


def _read_row(line: str, number: int, day: date) -> tuple:
    cells = line.split(",")
    if len(cells) != len(CSV_COLUMNS):
        raise InvalidDelivery(f"line {number}: expected {len(CSV_COLUMNS)} values, found {len(cells)}")

    if not ON_THE_HOUR.fullmatch(cells[0]):
        raise InvalidDelivery(f"line {number}: time must be a whole UTC hour")
    try:
        measured_at = _utc(cells[0])
    except ValueError:
        raise InvalidDelivery(f"line {number}: impossible time") from None
    if measured_at.date() != day:
        raise InvalidDelivery(f"line {number}: time is outside the measurement date")

    values = []
    for measurement, cell in zip(MEASUREMENTS, cells[1:], strict=True):
        if cell == "":  # the sensor failed
            values.append(None)
            continue
        where = f"line {number}: {measurement.column}"
        if not NUMBER.fullmatch(cell):
            raise InvalidDelivery(f"{where} is not a number: {cell[:20]}")
        if len(cell.partition(".")[2]) > measurement.decimals:
            raise InvalidDelivery(f"{where} has more than {measurement.decimals} decimals: {cell[:20]}")
        value = Decimal(cell)
        if not measurement.lowest <= value <= measurement.highest:
            raise InvalidDelivery(f"{where} is out of range: {cell[:20]}")
        # Same scale everywhere, so 6.5 and 6.50 count as the same reading. Adding 0 clears "-0".
        values.append(value.quantize(Decimal(1).scaleb(-measurement.decimals)) + 0)
    return (measured_at, *values)


def _hash_readings(rows: list[tuple]) -> str:
    """Fingerprint of the readings alone, so a resend with new metadata is still recognised."""
    lines = (
        ",".join([row[0].isoformat(), *("" if value is None else str(value) for value in row[1:])])
        for row in rows
    )
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()


def _utc(text: str) -> datetime:
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
