# Data contract

## The file

One CSV file is a full snapshot of one station's UTC day.

```
# station_id: ST-01
# measurement_date: 2025-01-01
# revision: 1
# produced_at: 2025-01-02T00:05:00Z
# delivery_id: D000001
measured_at,oxygen_mg_l,temperature_c,salinity_psu,nitrate_umol_l
2025-01-01T00:00:00Z,6.31,26.80,35.02,0.512
2025-01-01T01:00:00Z,6.05,26.71,35.01,
```

Files land in a folder named after the day they arrived: `arrived=2025-01-02/D000001.csv`.
Original files are never changed.

## Measurements

| Column | Unit | Decimals | Accepted range |
|---|---|---|---|
| `oxygen_mg_l` | mg/L | 2 | 0 to 20 |
| `temperature_c` | degrees Celsius | 2 | -2 to 45 |
| `salinity_psu` | PSU | 2 | 0 to 50 |
| `nitrate_umol_l` | umol/L | 3 | 0 to 50 |

Values are stored as exact decimals. "Low oxygen" means a stored value below 4.00 mg/L. That
threshold is a choice made for invented data, not a scientific limit.

## Missing data

- **No row** for an hour: the reading is missing.
- **Empty value**: that sensor failed. It is stored as null.

## Revisions

| What arrives | What happens |
|---|---|
| A new revision | Accepted. The highest accepted revision replaces the whole day. |
| A file with no rows | Accepted. It withdraws the day. |
| A lower revision after a higher one | Accepted and stored, but not marked newest. |
| A revision already accepted, with the same readings | Duplicate. Skipped. |
| A revision already accepted, with different readings | Rejected. The first one stays. |
| Any invalid value | The whole file is rejected. Earlier accepted revisions stay. |

Every delivery is recorded in the manifest, with a reason if it was not accepted.

A rejected revision number can be used again by a corrected file.

## Known gap

A file cut off exactly at the end of a line looks like a file with missing hours. If it is cut
right after the column header, it looks like a withdrawal. A `row_count` metadata line would
close this gap.
