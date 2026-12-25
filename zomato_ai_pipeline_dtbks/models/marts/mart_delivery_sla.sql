select
    city,
    hour(order_timestamp) as order_hour,
    count_if(is_delivered) as delivered_orders,
    round(median(delivery_time_min), 1) as p50,
    round(percentile(delivery_time_min, 0.9), 1) as p90
from {{ ref('fct_orders') }}
where is_delivered = true
group by
    city,
    hour(order_timestamp)