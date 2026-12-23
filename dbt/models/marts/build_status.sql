-- One row: the last ingested batch that all the other tables include.
--
-- dbt builds this after every other table, and skips it if one of them, or one of its tests, fails.
-- The run report refuses to run when this is behind the manifest.
--
-- depends_on: {{ ref('dim_station') }}
-- depends_on: {{ ref('dim_date') }}
-- depends_on: {{ ref('fct_environment_hourly') }}
-- depends_on: {{ ref('fct_environment_daily') }}
-- depends_on: {{ ref('fct_oxygen_events') }}
select max(batch_id) as last_batch
from {{ source('ingested', 'manifest') }}
