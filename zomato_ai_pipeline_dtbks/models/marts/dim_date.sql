with spine as (
    select explode(
        sequence(
            date '2024-01-01',
            date '2026-12-31',
            interval 1 day
        )
    ) as date_day
)

select
    date_day,
    year(date_day) as year,
    month(date_day) as month,
    date_format(date_day, 'MMM') as month_name,
    date_format(date_day, 'EEE') as day_name,
    (weekday(date_day) >= 5) as is_weekend
from spine