# Reef oxygen pipeline

A data pipeline for hourly readings from 60 simulated reef stations, built to find periods of low
oxygen. **All data is synthetic**, so nothing here describes a real reef.

The idea grew out of a university assignment, but this repo contains none of its data, instructions
or report.

## Status

Stage 2 of 6 is done: a data generator, safe ingestion into Parquet, and a star schema with
low-oxygen events. Everything is rebuilt in full each time. Automated checks on GitHub and incremental
loading are not built yet.

## Run it

You need [uv](https://docs.astral.sh/uv/).

```sh
uv run python -m reef_pipeline.generate --size small   # 4 stations, 14 days
uv run python -m reef_pipeline.ingest
uv run dbt build --project-dir dbt --profiles-dir dbt  # tables and data tests
uv run python -m reef_pipeline.evaluate                # compare with the answer key
```

Use `--size full` for 60 stations and 180 days. The generator will not overwrite existing data, so
delete `data/` first. The tables end up in `data/warehouse.duckdb`.

```sh
uv run pytest           # tests on small datasets
uv run pytest -m full   # the full-size dataset
```

- [docs/data-contract.md](docs/data-contract.md): the rules for delivery files
- [docs/data-model.md](docs/data-model.md): the tables, the event rule and how well it did
