# Reef oxygen pipeline

A data pipeline for hourly readings from 60 simulated reef stations, built to find periods of low
oxygen. **All data is synthetic**, so nothing here describes a real reef.

The idea grew out of a university assignment, but this repo contains none of its data, instructions
or report.

## Status

Stage 1 of 6 is done: a data generator, and safe ingestion into Parquet. The SQL models, event
detection and scheduled checks are not built yet.

## Run it

You need [uv](https://docs.astral.sh/uv/).

```sh
uv run pytest                                          # tests
uv run python -m reef_pipeline.generate --size small   # 4 stations, 14 days
uv run python -m reef_pipeline.ingest
```

Use `--size full` for 60 stations and 180 days. The generator will not overwrite existing data, so
delete `data/` first.

The rules for delivery files are in [docs/data-contract.md](docs/data-contract.md).
