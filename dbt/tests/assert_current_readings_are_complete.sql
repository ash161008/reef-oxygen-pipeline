-- Every current delivery must have all the rows the manifest says were stored.
with loaded as (
    select delivery_id, count(*) as row_count
    from {{ ref('fct_environment_hourly') }}
    group by delivery_id
)

select current_delivery.delivery_id, current_delivery.rows_stored, loaded.row_count
from {{ ref('int_current_deliveries') }} as current_delivery
left join loaded using (delivery_id)
where current_delivery.rows_stored != coalesce(loaded.row_count, 0)
