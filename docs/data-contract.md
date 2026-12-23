# Data contract

## The file

One CSV file is a full snapshot of one station's UTC day.

```
# station_id: ST-01
# measurement_date: 2025-01-01
# revision: 1
# produced_at: 2025-01-02T00:05:00Z
# delivery_id: D000001
# row_count: 2
measured_at,oxygen_mg_l,temperature_c,salinity_psu,nitrate_umol_l
2025-01-01T00:00:00Z,6.31,26.80,35.02,0.512
2025-01-01T01:00:00Z,6.05,26.71,35.01,
```

Files land in a folder named after the day they arrived: `arrived=2025-01-02/D000001.csv`.
Original files are never changed.

All six metadata lines are required. `row_count` is the number of reading rows, so a withdrawal
says `0`. Every file must end with a newline. A file that fails either check is rejected, which
means a file cut off at any point is caught.

## Sending a file

1. Write it in its arrival folder under a temporary name ending in `.tmp`, such as
   `D000001.csv.tmp`.
2. When it is complete, rename it to end in `.csv`.

The rename is required. Without it, ingestion could read a half-written file, reject it, and then
stop on the next run because the finished file no longer matches what was read.

- An arrival folder whose name is not `arrived=` and a real date stops the run before anything is
  loaded.
- A folder dated after today is ignored, with a warning, until that day comes. Days and arrival dates
  are in UTC, and today comes from the computer's clock.
- If there is nothing to load and nothing was loaded before, ingestion says there are no files yet and
  stops.
- Anything else that is not a `.csv` file in an arrival folder is ignored, with a warning. That
  includes `.tmp` files, so a warning about one can simply mean it is still being written.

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
| A delivery ID already accepted for another station, day or revision | Rejected, even if the readings match another file. |
| Any invalid value | The whole file is rejected. Earlier accepted revisions stay. |
| A station that is not on the list | Rejected. |
| A day outside that station's dates | Rejected. |
| A day that had not finished when the file arrived | Rejected. |

Every delivery is recorded in the manifest, with a reason if it was not accepted.

## Station list

`reference/stations.csv` lists every station that should report, with its name, zone, depth in
metres, and first and last date. It is the only source for which stations and dates are expected,
so a day that was never sent can be recognised.

Ingestion needs the list, and stops before judging any file if it is missing or broken, has no
stations, or has a first date after its last date. Once the list is fixed, the files load as usual. A
misplaced file is rejected on its own, so it does not hold up the others.

A file is judged once. After adding a station or changing its dates, send the rejected files again as
new files. Taking a station off the list, or shortening its dates, does not undo what was accepted. The
next build fails a test only if current readings now fall outside the list.

## Reusing a revision number or delivery ID

- **After a rejection: yes.** A fixed file can use the same revision number and delivery ID as its
  rejected version, because a rejected file reserves nothing. It must arrive as a new file, not
  overwrite the rejected one. The manifest then has two rows for that delivery ID, only one of
  them accepted.
- **After acceptance: no.** A correction needs a higher revision and a new delivery ID.
- **An exact resend is fine.** It has the same station, day, revision, readings and
  delivery ID, and is recorded as a duplicate.

## If a loaded file changes

Ingestion compares every loaded file with the SHA-256 hash in the manifest. If one has changed, it
stops before loading anything, and names the file and its original hash. What is already stored is
not affected. To recover:

1. Move the changed copy out of the landing folder, and keep it.
2. Put the original back from a backup or the sender, at the same path. Check that
   `shasum -a 256 <file>` prints the hash from the message.
3. If the change was a real correction, send it as a new file with a higher revision and a new
   delivery ID.
4. Run ingestion again.

If the original is lost, do step 1 and leave the path empty. Ingestion will run and the stored
readings stay valid, but they can no longer be rebuilt from the original files.

## When arrival order matters

Files load by arrival date, then by file name. These are the only cases where a different order
gives a different result:

| Case | What depends on order | Affects the final readings? |
|---|---|---|
| 1. Two files share a station, date and revision, but their readings differ | The first is accepted and the second rejected | Yes |
| 2. Two different deliveries share a delivery ID | The first is accepted and the second rejected | Yes |
| 3. Two files have the same station, date, revision and readings, but different delivery IDs | Which delivery ID is stored; the other file is the duplicate | No |
| 4. An older revision arrives after a newer one | The `newest_when_loaded` flag in the manifest | No |

Cases 1 and 2 are sender mistakes. Both leave a rejected row in the manifest with the reason, so
they can be found and fixed. For case 4, find the newest revision by comparing revision numbers
of accepted deliveries in the manifest, not by using the flag.

Batch numbers and load times also differ between runs, but they only describe the loading.
