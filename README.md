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
   that new files affect. The [data model](docs/data-model.md) explains them.
3. **The comparison** checks the finished tables against the answer key.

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

| Command | What it does |
|---|---|
| `make all` | Generate, ingest, build and compare, on the small dataset |
| `make test` | Run the tests |
| `make lint` | Check the Python style |
| `make rebuild` | Build the tables again from the start, instead of updating them |
| `make full` | The same as `make all` with 60 stations for 180 days, in `data/full` |
| `make hard` | The same with noisy data close to the threshold, in `data/hard` |
| `make clean` | Delete the generated data and tables |

## How well it finds events

| Dataset | Planted | Found | Missed | Split | False |
|---|---|---|---|---|---|
| Full: readings stay clear of the threshold | 240 | 238 | 2 | 0 | 0 |
| Hard: noisy, close to the threshold | 180 | 171 | 9 | 0 | 45 |

**The full dataset is easy, so its result says little.** On the hard one, about one detected event in
five is false: noise stretches a dip of three to five hours to the six that count as an event. The
[data model](docs/data-model.md#how-detected-events-compare-with-planted-ones) explains the errors.
The rule was not adjusted to improve either result.

The threshold and the event rule are choices made for invented data, not scientific limits.

## Status

Finished:

- Generator with planted events, faults and an answer key
- Ingestion that is safe to repeat and to interrupt
- Star schema, event detection and data tests
- Incremental loading, tested to give the same result as a full rebuild
- One command to run it all, and automatic checks on GitHub

Not finished:

- Benchmarks
- Running on AWS

## Licence

[MIT](LICENSE)
