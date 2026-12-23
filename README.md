# Reef oxygen pipeline

**All data here is synthetic.** A generator makes it up, so nothing in this repo describes a real
reef or shows that anything works on real sensors.

This is a data pipeline for hourly readings from 60 simulated reef stations. It answers three
questions: which stations had low-oxygen events, how long did they last, and how complete was the
data?

The generator causes trouble on purpose: files arrive late, twice, corrected, broken or not at all.
It also writes an answer key, so tests can check that each problem was handled as intended.

The idea grew out of a university assignment, but this repo contains none of its data, instructions
or report.

## How it works

```mermaid
flowchart LR
    G[Generator] --> F[Daily CSV files]
    G --> S[Station list]
    G --> K[Answer key]
    F -->|check and load| P[Parquet readings<br/>and manifest]
    P -->|dbt and DuckDB| T[Tables]
    S --> T
    T --> C[Comparison]
    K --> C
```

1. **Ingest** checks each file against a [data contract](docs/data-contract.md) and stores every
   accepted version as Parquet. A manifest records what happened to each file. Loading twice adds
   nothing, and an interrupted load recovers on the next run.
2. **dbt** picks the current version of each day, then builds station and date dimensions, hourly and
   daily tables, and a table of low-oxygen events. The hourly and daily tables only update the days
   affected by new files or by a changed threshold. The [data model](docs/data-model.md) explains them.
3. **The run report** says what changed: files, days and events, and which stations sent nothing. It
   stops with an error if the counts do not add up.
4. **The comparison** checks the finished tables against the answer key.

## Run it

You need git, make and [uv](https://docs.astral.sh/uv/getting-started/installation/), on macOS or
Linux. uv installs Python and the packages.

```sh
git clone https://github.com/ash161008/reef-oxygen-pipeline.git
cd reef-oxygen-pipeline
make all
```

This runs everything on a small dataset: 4 stations for 14 days. The tables end up in
`data/small/warehouse.duckdb`. Running it again reuses the same data and adds nothing.
To see the tables grow one day at a time, use `make replay`.

| Command | What it does |
|---|---|
| `make all` | Generate, ingest, build, report and compare, on the small dataset |
| `make replay` | The small dataset one arrival day at a time, with a report after each |
| `make demo` | A late correction removes an event, and the old file does not bring it back |
| `make test` | Run the tests |
| `make lint` | Check the Python style |
| `make rebuild` | Build the tables again from the start, instead of updating them |
| `make full` | The same as `make all` with 60 stations for 180 days, in `data/full` |
| `make benchmark` | Time an incremental update against a full rebuild |
| `make hard` | The same with noisy data close to the threshold, in `data/hard` |
| `make clean` | Delete the generated folders and tables, including any files you put inside those folders |

## Results

### A detected event

![Oxygen at station ST-19 falls below 4 mg/L at 21:00 on 18 January 2025 and recovers at 15:00 the next day](docs/event.svg)

This one is from the hard dataset, and was picked because it shows the rule at work. One noisy reading
goes above the threshold at midday, but it takes two in a row to end an event.

### The events table

Four rows from the full dataset, chosen to show each status. `end_unknown` means the data stopped
before the event did, and `active` that it was still going on the last day.

| event_id | status | started_at_utc | ended_at_utc | low_hours | missing_hours | min_oxygen_mg_l |
|---|---|---|---|---|---|---|
| ST-01-20250208T21 | ended | 2025-02-08 21:00 | 2025-02-09 18:00 | 21 | 0 | 2.11 |
| ST-01-20250629T11 | active | 2025-06-29 11:00 | | 13 | 0 | 2.65 |
| ST-08-20250317T21 | end_unknown | 2025-03-17 21:00 | | 27 | 0 | 2.18 |
| ST-09-20250425T11 | ended | 2025-04-25 11:00 | 2025-04-26 12:00 | 23 | 2 | 2.23 |

### A late correction

`make demo` runs the pipeline three times. This is its real output:

```text
== 1. Three days arrive. The second has ten low hours.
Files:  3 new = 3 accepted + 0 duplicate + 0 rejected (0 before, 3 now)
Days:   3 added, 0 changed, 0 removed (0 before, 3 now)
Events: 1 added, 0 changed, 0 removed (0 before, 1 now)
          added ST-01-20250102T08: ended, 10 low hours, ended 2025-01-02 18:00
Quiet:  no stations

== 2. A late correction says oxygen was normal that day.
Files:  1 new = 1 accepted + 0 duplicate + 0 rejected (3 before, 4 now)
Days:   0 added, 1 changed, 0 removed (3 before, 3 now)
          changed ST-01 2025-01-02: received, delivery original -> correction
Events: 0 added, 0 changed, 1 removed (1 before, 0 now)
          removed ST-01-20250102T08: ended, 10 low hours, ended 2025-01-02 18:00
Quiet:  no stations

== 3. The original file is sent again.
Files:  1 new = 0 accepted + 1 duplicate + 0 rejected (4 before, 5 now)
Days:   0 added, 0 changed, 0 removed (3 before, 3 now)
Events: 0 added, 0 changed, 0 removed (0 before, 0 now)
Quiet:  no stations
```

### Incremental against full rebuild

**At this size, incremental loading is not faster.** One new day of 59 files was added to the full
dataset with 169 days already loaded. These are medians of seven rounds on a laptop, from
`make benchmark`:

| | Incremental | Full rebuild |
|---|---|---|
| Whole `dbt build`, with tests | 3.24 s | 3.24 s |
| Hourly and daily tables only | 0.31 s | 0.32 s |

DuckDB rebuilds about 240,000 rows in a fraction of a second, and most of the time goes on starting dbt and
running its tests. What incremental loading does give here is that unaffected rows stay untouched, so
`updated_at_utc` shows when a day really last changed. It costs more code and more ways to go wrong.

## How well it finds events

| Dataset | Planted | Found | Missed | Split | False |
|---|---|---|---|---|---|
| Full: readings stay clear of the threshold | 240 | 238 | 2 | 0 | 0 |
| Hard: noisy, close to the threshold | 180 | 171 | 9 | 0 | 45 |

**The full dataset is easy, so its result says little.** On the hard one, only 62 of the 171 found
events have the exact start and end, and about one detected event in
five is false: noise stretches a dip of three to five hours to the six that count as an event. The
[data model](docs/data-model.md#how-detected-events-compare-with-planted-ones) explains the errors.
The rule was not adjusted to improve either result.

The threshold and the event rule are choices made for invented data, not scientific limits. The
comparison and the chart assume the default threshold of 4.00 mg/L.

## Status

Finished:

- Generator with planted events, faults and an answer key
- Ingestion that is safe to repeat and to interrupt
- Star schema, event detection and data tests
- Incremental loading, tested to give the same result as a full rebuild
- Daily replay and a run report
- One command to run it all, and automatic checks on GitHub

Out of scope: scheduling and cloud deployment.

## Licence

[MIT](LICENSE)
