-- Average daily units per family under each condition, against the family's overall average.

with daily as (

    select
        s.sales_date,
        s.item_family,
        sum(s.qty) as qty,
        bool_or(c.is_holiday) as is_holiday,
        bool_or(c.is_ramadan) as is_ramadan,
        bool_or(c.is_eid_al_fitr) as is_eid_al_fitr,
        avg(c.temp_max_c) as temp_max_c,
        max(c.precipitation_mm) as precipitation_mm,
        max(c.day_of_week) as day_of_week
    from {{ ref('fct_sales_daily') }} as s
    inner join {{ ref('int_calendar__daily') }} as c on s.city = c.city and s.sales_date = c.calendar_date
    where not s.is_data_gap
    group by s.sales_date, s.item_family

),

conditions as (

    select
        item_family,
        'ramadan' as driver,
        case when is_ramadan then 'yes' else 'no' end as bucket,
        qty
    from daily
    union all
    select
        item_family,
        'public_holiday' as driver,
        case when is_holiday then 'yes' else 'no' end as bucket,
        qty
    from daily
    union all
    select
        item_family,
        'eid_al_fitr' as driver,
        case when is_eid_al_fitr then 'yes' else 'no' end as bucket,
        qty
    from daily
    union all
    select
        item_family,
        'max_temperature' as driver,
        case when temp_max_c >= 35 then '3 35C+' when temp_max_c >= 25 then '2 25-35C' else '1 below 25C' end as bucket,
        qty
    from daily
    union all
    select
        item_family,
        'weekday' as driver,
        case when day_of_week in (4, 5) then 'thu-fri' else 'other' end as bucket,
        qty
    from daily

)

select
    item_family,
    driver,
    bucket,
    count(*) as day_count,
    round(avg(qty), 1) as avg_daily_units,
    round(avg(qty) / avg(avg(qty)) over (partition by item_family, driver) * 100 - 100, 1) as pct_vs_family_avg
from conditions
group by item_family, driver, bucket
