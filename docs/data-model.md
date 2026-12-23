# Data model

dbt reads the ingested Parquet files and builds these tables in DuckDB. All times are UTC.

| Table | One row is | Built from |
|---|---|---|
| `dim_station` | a station on the station list | station list |
| `dim_date` | a date in the survey period | station list |
| `fct_environment_hourly` | a station and hour with a current reading | manifest, readings |
| `fct_environment_daily` | a station and expected date, even with no data | hourly table, station list |
| `fct_oxygen_events` | a low-oxygen event at one station | hourly table, station list |
| `build_status` | the last ingested batch the other tables include | manifest |

A date is expected once a file that arrived later is in the manifest, because a day's file arrives the
day after at the earliest. Dates still to come are not reported as missing.

Arrivals dated after today's real UTC date are ignored. If nothing has arrived yet, no days are expected
and no station is quiet. `make replay` shows a run for each arrival day.

## What each run updates

The hourly and daily tables are incremental. The others are small or, for events, need the whole
timeline, and are rebuilt in full.

- **Hourly:** readings whose delivery no longer counts are deleted, then readings of new current
  deliveries are added. The delete is what makes a withdrawal work, as it brings no rows of its own.
- **Daily:** a day is replaced if its status or its current delivery changed, or if its hourly rows are
  newer than its daily row. This includes days where only a rejected file arrived.

Each run compares the tables with the manifest instead of remembering when it last ran. A run that
stops halfway is therefore finished by the next one. Each table changes in one transaction, but the
tables do not change together: after an interrupted run, the hourly table can be ahead of the daily
one until the next run.

`updated_at_utc` shows which run wrote a row. It is the only column that a full rebuild changes.

A change to `low_oxygen_mg_l` can rewrite days without any new files. The next run replaces the
readings marked with the old threshold and the days they belong to, even if an earlier attempt stopped
halfway. The test
`assert_daily_matches_hourly` fails if the two tables ever disagree about reported, valid or low hours,
or the lowest oxygen.

`tests/test_incremental.py` checks that incremental results equal a full rebuild for three arrival
orders, after two kinds of interrupted run, and after a correction, a withdrawal and a rejected file.
It also checks that no other day is rewritten.

## Which reading counts

For each station and day, the highest accepted revision in the **manifest** counts, and readings
are joined to it by delivery ID. Choosing from the readings instead would be wrong: a withdrawal has
no readings, so the withdrawn day would come back. On the full dataset that mistake gives 255,500
rows instead of 254,204, and the test `assert_no_replaced_readings` fails.

## Daily status

- `received`: the current delivery has readings.
- `withdrawn`: the current delivery is empty.
- `rejected_only`: at least one file arrived, but none were accepted. The manifest has the reasons.
- `never_sent`: no file is known for the day.

A rejected file only counts if its station and date could be read. If not, it cannot be tied to a
day, so the day shows as `never_sent` and the file appears only in the manifest.

`low_oxygen_hours` is 0 both when oxygen was fine and when there was no oxygen data. Read it together
with `valid_oxygen_hours`.

## Run report

`python -m reef_pipeline.report` compares the tables with a snapshot from the last report. If a run
stops halfway, the next report therefore covers its work too. Every dbt run clears `build_status` first,
and fills it in at the end only if every table was built and every test passed. The report refuses to run
when it is empty or behind the manifest, so also after `dbt run` or `dbt build --select`.

- **Files** are counted by status. Accepted files that a newer revision overrides are pointed out.
- **Days** are changed if their status or current delivery changed, and added when they become expected.
- **Events** are identified by station and first low hour. If a correction moves the start, the report
  shows one event removed and one added.
- **Quiet** stations have no file at all for the latest expected day. A rejected file counts as a sign
  of life. The latest expected day comes from the files, so if every station stops at once, no
  station is listed. With `--today`, the report then warns that nothing arrived that day.

## Event rule

An hour is **low** if oxygen is below 4.00 mg/L and **high** otherwise. It is **missing** if there is
no reading or the oxygen sensor failed.

- **Start:** six low hours, with no high hour among them. The event starts at the first and is
  confirmed at the sixth. One or two missing hours in a row are allowed, but do not count as low.
- **End:** two high hours in a row. The event ends at the first and is confirmed at the second. A
  single high hour does not end it, and a missing hour between two high hours restarts the count.
- **End unknown:** three missing hours in a row.
- **Active:** neither had happened by the station's last expected hour.

After an event ends or is lost, six new low hours are needed for another one.

`tests/fixtures/event_examples.json` has worked examples. The settings are in
`dbt/dbt_project.yml`. They are choices made for invented data, not scientific limits. The
comparison below and the chart in the README assume 4.00 mg/L. They do not follow a changed `low_oxygen_mg_l`.

## How detected events compare with planted ones

`python -m reef_pipeline.evaluate` compares the finished tables with the generator's answer key.

Neither dataset shows that the rule would work on real sensors.

### Full dataset: easy

Planted events stay at or below 3.80 mg/L and normal readings stay at or above 4.50, so nothing is
ever close to the threshold. With seed 42:

| Result | Count |
|---|---|
| Planted events | 240 |
| Matched | 238 |
| of which with the exact start and end | 229 |
| Missed | 2 |
| Split into several | 0 |
| False | 0 |

An event is matched if exactly one detected event overlaps it. All 11 differences come from oxygen
readings lost to planted faults:

- **Two missed:** a day that was withdrawn or never sent removed almost the whole event. Too few low
  hours were left to confirm it.
- **Four start late, by 1, 1, 2 and 18 hours:** the first low hours are missing.
- **Two end late, by 1 and 2 hours:** an hour around the recovery is missing.
- **Three have no known end:** at least three hours in a row are missing just as the event ended, or
  before it did.

The rule was not adjusted after seeing these results.

No event is split because splitting needs at least three hours missing in a row with six low hours on
both sides, which does not happen here.

### Hard dataset: noisy and close to the threshold

`make hard` uses 30 stations for 90 days. Events last 6 to 18 hours and dips 3 to 5, at 2.9 to 3.9
mg/L, with gradual edges at 4.1 to 4.3. Sensor noise has a standard deviation of 0.25 mg/L. The
faults are the same as in the other datasets. With seed 42:

| Result | Count |
|---|---|
| Planted events | 180 |
| Matched | 171 |
| of which with the exact start and end | 62 |
| Missed | 9 |
| Split into several | 0 |
| False | 45 |

So 45 of the 216 detected events, about one in five, are false.

- **False:** all 45 are short dips, and 31 of them lasted five hours. The edges are so close to the
  threshold that noise makes an extra hour or more look low, which is enough to reach six.
- **Missed:** noise lifted readings above the threshold in six events, readings were lost in two, and
  both happened in one. Before an event is confirmed, a single high reading restarts the count of six.
  Short events have no hours to spare: six of the nine lasted six or seven hours.
- **Wrong start or end:** the start is exact in 109 of the 171 matches. Early starts are low readings
  at the edge. Of the 24 late starts, 19 follow a high reading in the first hours and five follow lost
  readings. Four events end hours early, because two high readings in a row look like a recovery.
- **Split:** possible, but rare. It needs two high readings in a row, or three missing hours, with six
  low hours on both sides.

The rule was not changed after seeing this. A smoothed reading, or a lower threshold for starting than
for ending, would probably help, but choosing one needs data that was not used to judge it.

The dataset itself was changed once after a first look. In the first version events lasted at most 10
hours and had sharp edges, so splits were impossible and false events very unlikely (it gave none). The
change made the result worse, not better.
