{# Runs before anything is built. The batch is read now, so files ingested during the build are not
   claimed to be in the tables. #}
{% macro clear_build_status() %}
create or replace table {{ target.schema }}.build_status as
select null::integer as last_batch, max(batch_id) as batch_at_start
from {{ source('ingested', 'manifest') }}
{% endmacro %}

{# Runs after everything, even after a failure. Only "dbt build" with every model and test passing
   counts: "dbt run" skips the tests, and --select leaves things out. #}
{% macro record_build(results) %}
{% if execute %}
    {% set passed = results | selectattr('status', 'in', ['success', 'pass']) | map(attribute='node.unique_id') | list %}
    {% set needed = graph.nodes.values() | selectattr('resource_type', 'in', ['model', 'test'])
        | map(attribute='unique_id') | reject('in', passed) | list %}
    {% if needed | length == 0 %}
        update {{ target.schema }}.build_status set last_batch = batch_at_start
    {% endif %}
{% endif %}
{% endmacro %}
