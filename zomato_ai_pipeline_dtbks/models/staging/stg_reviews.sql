select
    r.review_id,
    r.order_id,
    try_cast(r.user_id as bigint) as customer_id,
    try_cast(r.restaurant_id as bigint) as restaurant_id,
    try_cast(r.rating as int) as rating,
    cast(r.comment as string) as comment,
    try_cast(r.review_date as date) as review_date,
    res.city as city
from {{ source('raw', 'reviews') }} r
left join {{ ref('stg_restaurants') }} res
    on try_cast(r.restaurant_id as bigint) = res.restaurant_id
where r.comment is not null