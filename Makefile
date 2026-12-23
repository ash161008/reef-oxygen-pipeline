# Everything runs with the exact package versions in uv.lock.
RUN := uv run --locked
KEY := truth/expected_accepted_readings.csv
SIZE ?= small

# Run as if it were another day, for example: make all TODAY=2025-01-15. The default is the real date.
TODAY ?=

.PHONY: all full hard test lint check-rerun rebuild replay demo benchmark clean pipeline

# The whole pipeline on the small dataset: 4 stations, 14 days.
all:
	@$(MAKE) --no-print-directory pipeline SIZE=small

# The same on the full dataset: 60 stations, 180 days.
full:
	@$(MAKE) --no-print-directory pipeline SIZE=full

# Noisy oxygen close to the threshold: 30 stations, 90 days.
hard:
	@$(MAKE) --no-print-directory pipeline SIZE=hard

test:
	$(RUN) pytest

lint:
	$(RUN) ruff check

pipeline: data/$(SIZE)/$(KEY)
	$(RUN) python -m reef_pipeline.ingest --landing data/$(SIZE)/landing --store data/$(SIZE)/ingested
	REEF_DATA=data/$(SIZE) REEF_TODAY=$(TODAY) $(RUN) dbt build --project-dir dbt --profiles-dir dbt
	$(RUN) python -m reef_pipeline.report --data data/$(SIZE) $(if $(TODAY),--today $(TODAY))
ifeq ($(TODAY),)
	$(RUN) python -m reef_pipeline.evaluate --data data/$(SIZE)
else
	@echo "Not compared with the answer key, which covers the whole period."
endif

# Throw the tables away and build them again from the ingested files. Needed after changing the
# columns of a table. For the full dataset: make rebuild SIZE=full
rebuild:
	REEF_DATA=data/$(SIZE) REEF_TODAY=$(TODAY) $(RUN) dbt build --full-refresh --project-dir dbt --profiles-dir dbt

# Generate only if the data is not there yet. This is the last file the generator writes.
data/%/$(KEY):
	$(RUN) python -m reef_pipeline.generate --size $* --out data/$*

# The small dataset again, one arrival day at a time, as a daily job would. Keeps nothing.
replay: data/small/$(KEY)
	$(RUN) python -m reef_pipeline.replay --data data/small

# A late correction removes an event, and the old file does not bring it back. Keeps nothing.
demo:
	$(RUN) python -m reef_pipeline.demo

# One day's update against a full rebuild, on the full dataset. Keeps nothing.
benchmark:
	$(RUN) python -m reef_pipeline.benchmark

# Run "make all" first. Fails if a second ingest adds or changes any stored file.
check-rerun:
	@find data/small/ingested -type f -exec shasum -a 256 {} + | sort > data/small/before.txt
	@test -s data/small/before.txt
	$(RUN) python -m reef_pipeline.ingest --landing data/small/landing --store data/small/ingested
	@find data/small/ingested -type f -exec shasum -a 256 {} + | sort | diff data/small/before.txt - \
		&& echo "The second ingest added nothing."

# Deletes only what the commands above create. Your own files in data/ are left alone.
clean:
	rm -rf dbt/target dbt/logs
	@for size in small full hard; do \
		for name in landing reference truth ingested before.txt last_report.json last_report.tmp warehouse.duckdb warehouse.duckdb.wal; do \
			rm -rf "data/$$size/$$name"; \
		done; \
		rmdir "data/$$size" 2>/dev/null || true; \
	done
	@rmdir data 2>/dev/null || true
