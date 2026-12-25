-- One row per city and day, from the first business day to the end of the forecast horizon, with the
-- weather, public holidays, Ramadan and Eid. Integer series, so the spine never depends on the session time zone.

with bounds as (

    select
        min(business_date) as first_date,
        max(business_date) + {{ var('forecast_horizon_days') }} as last_date
    from {{ ref('stg_pos__orders') }}

),

days as (

    select b.first_date + n as calendar_date
    from bounds as b
    cross join generate_series(0, b.last_date - b.first_date) as n

),

cities as (

    select distinct city from {{ ref('stg_pos__orders') }}

),

periods as (

    select * from {{ ref('ramadan_periods') }}

)

select
    c.city,
    d.calendar_date,
    extract(isodow from d.calendar_date)::integer as day_of_week,
    extract(month from d.calendar_date)::integer as month_of_year,
    h.holiday_date is not null as is_holiday,
    h.holiday_name,
    exists(
        select 1 from periods as p
        where p.period_type = 'ramadan' and d.calendar_date between p.start_date and p.end_date
    ) as is_ramadan,
    exists(
        select 1 from periods as p
        where p.period_type = 'eid_al_fitr' and d.calendar_date between p.start_date and p.end_date
    ) as is_eid_al_fitr,
    w.temp_max_c,
    w.temp_min_c,
    w.precipitation_mm
from days as d
cross join cities as c
left join {{ ref('stg_holidays__eg') }} as h on d.calendar_date = h.holiday_date
left join {{ ref('stg_weather__daily') }} as w on c.city = w.city and d.calendar_date = w.weather_date
