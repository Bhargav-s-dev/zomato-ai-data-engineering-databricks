select
    order_date,
    city,
    count(*) as orders,
    count_if(is_delivered) as delivered_orders,

    round(
        coalesce(
            try_divide(
                count_if(order_status = 'Cancelled'),
                count(*)
            ), 0
        ), 4
    ) as cancel_rate,

    sum(if(is_delivered, sales_amount, 0)) as gmv,

    round(
        coalesce(
            try_divide(
                sum(if(is_delivered, sales_amount, 0)),
                count_if(is_delivered)
            ), 0
        ), 2
    ) as aov

from {{ ref('fct_orders') }}
group by order_date, city