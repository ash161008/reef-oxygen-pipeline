"""What a delivery file may contain. docs/data-contract.md explains it in words."""

from dataclasses import dataclass
from decimal import Decimal

import pyarrow as pa


@dataclass(frozen=True)
class Measurement:
    column: str
    unit: str
    digits: int  # total digits stored
    decimals: int  # digits after the point
    lowest: Decimal
    highest: Decimal


# The limits catch broken sensors and wrong units. They are not scientific limits.
MEASUREMENTS = (
    Measurement("oxygen_mg_l", "mg/L", 4, 2, Decimal("0"), Decimal("20")),
    Measurement("temperature_c", "degrees Celsius", 4, 2, Decimal("-2"), Decimal("45")),
    Measurement("salinity_psu", "PSU", 4, 2, Decimal("0"), Decimal("50")),
    Measurement("nitrate_umol_l", "umol/L", 5, 3, Decimal("0"), Decimal("50")),
)

METADATA_KEYS = ("station_id", "measurement_date", "revision", "produced_at", "delivery_id", "row_count")
CSV_COLUMNS = ("measured_at", *(m.column for m in MEASUREMENTS))

UTC_TIME = pa.timestamp("us", tz="UTC")

# Decimals, not floats, so "below 4.00" means exactly that.
READINGS_SCHEMA = pa.schema(
    [
        pa.field("station_id", pa.string(), nullable=False),
        pa.field("measured_at", UTC_TIME, nullable=False),
        *(
            pa.field(m.column, pa.decimal128(m.digits, m.decimals), metadata={"unit": m.unit})
            for m in MEASUREMENTS
        ),
        pa.field("revision", pa.int32(), nullable=False),
        pa.field("delivery_id", pa.string(), nullable=False),
    ]
)

# Fields read from inside the file are null when a rejected file was too broken to read them.
MANIFEST_SCHEMA = pa.schema(
    [
        pa.field("batch_id", pa.int32(), nullable=False),
        pa.field("path", pa.string(), nullable=False),
        pa.field("file_sha256", pa.string(), nullable=False),
        pa.field("status", pa.string(), nullable=False),  # accepted, duplicate or rejected
        pa.field("reason", pa.string()),
        pa.field("station_id", pa.string()),
        pa.field("measurement_date", pa.date32()),
        pa.field("revision", pa.int32()),
        pa.field("delivery_id", pa.string()),
        pa.field("readings_sha256", pa.string()),
        pa.field("produced_at", UTC_TIME),
        pa.field("arrived_on", pa.date32(), nullable=False),
        pa.field("ingested_at", UTC_TIME, nullable=False),
        pa.field("rows_in_file", pa.int32()),
        pa.field("rows_stored", pa.int32(), nullable=False),
        # True if no higher revision had been accepted yet. A later file can overtake it.
        pa.field("newest_when_loaded", pa.bool_(), nullable=False),
    ]
)
