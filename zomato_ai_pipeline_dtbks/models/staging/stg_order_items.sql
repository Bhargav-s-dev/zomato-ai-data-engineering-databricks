select
    order_item_id,
    order_id,
    r_id as restaurant_id,
    f_id,
    cast(price as decimal(10,2)) as price,
    cast(quantity as int) as quantity,
    cast(line_amount as decimal(10,2)) as line_amount
from {{ source('raw', 'order_items') }}