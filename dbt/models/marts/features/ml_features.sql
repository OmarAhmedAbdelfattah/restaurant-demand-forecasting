-- One row per branch, item and day, history plus the forecast horizon (qty is null there). Every
-- demand feature is lagged at least 7 days, so a row can be predicted a week ahead. Data-gap days are
-- null, not zero, so they do not drag the lags and rolling means down.

with history as (

    select
        sales_date,
        branch_id,
        city,
        item_id,
        item_family,
        case when is_data_gap then null else qty end as qty,
        is_data_gap
    from {{ ref('fct_sales_daily') }}

),

last_day as (

    select max(sales_date) as last_date from history

),

series as (

    select distinct
        branch_id,
        city,
        item_id,
        item_family
    from history

),

horizon as (

    select
        h.last_date + n as sales_date,
        k.branch_id,
        k.city,
        k.item_id,
        k.item_family,
        null::bigint as qty,
        false as is_data_gap
    from last_day as h
    cross join generate_series(1, {{ var('forecast_horizon_days') }}) as n
    cross join series as k

),

combined as (

    select * from history
    union all
    select * from horizon

)

select
    c.sales_date,
    c.branch_id,
    c.item_id,
    c.item_family,
    c.qty,
    c.is_data_gap,
    cal.day_of_week,
    cal.month_of_year,
    cal.is_holiday,
    cal.is_ramadan,
    cal.is_eid_al_fitr,
    cal.temp_max_c,
    cal.temp_min_c,
    cal.precipitation_mm,
    lag(c.qty, 7) over w as lag_7,
    lag(c.qty, 14) over w as lag_14,
    lag(c.qty, 28) over w as lag_28,
    avg(c.qty) over (w rows between 13 preceding and 7 preceding) as rolling_mean_7,
    avg(c.qty) over (w rows between 34 preceding and 7 preceding) as rolling_mean_28
from combined as c
left join {{ ref('int_calendar__daily') }} as cal on c.city = cal.city and c.sales_date = cal.calendar_date
window w as (partition by c.branch_id, c.item_id order by c.sales_date)
