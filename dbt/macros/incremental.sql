{# Both macros run just before new rows are inserted, in the same transaction. If the insert fails,
   the deleted rows come back. They do nothing when a table is built for the first time or in full. #}

{% macro delete_replaced_readings() %}
{% if is_incremental() %}
delete from {{ this }}
where delivery_id not in (select delivery_id from {{ ref('int_current_deliveries') }})
    -- The threshold has changed since these were written. Whole deliveries go, so whole ones are added.
    or delivery_id in (
        select delivery_id from {{ this }}
        where is_low_oxygen is distinct from (oxygen_mg_l < {{ var('low_oxygen_mg_l') }})
    )
{% endif %}
{% endmacro %}

{% macro delete_unexpected_days() %}
{% if is_incremental() %}
delete from {{ this }}
where (station_id, measurement_date) not in (
    select (station_id, measurement_date) from {{ ref('int_station_days') }}
)
{% endif %}
{% endmacro %}

{# When this dbt run started, in UTC. Every row written by one run gets the same value. #}
{% macro run_time() %}'{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}'::timestamp{% endmacro %}
