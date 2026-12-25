-- Open-Meteo returns parallel arrays (time, max, min, precipitation); they are zipped back into rows.

with responses as (

    select
        payload,
        _loaded_at::timestamptz as loaded_at
    from {{ source('raw', 'weather_daily') }}

),

days as (

    select
        r.payload ->> 'city' as city,
        t.day::date as weather_date,
        (r.payload -> 'daily' -> 'temperature_2m_max' ->> (t.n::integer - 1))::numeric(5, 1) as temp_max_c,
        (r.payload -> 'daily' -> 'temperature_2m_min' ->> (t.n::integer - 1))::numeric(5, 1) as temp_min_c,
        (r.payload -> 'daily' -> 'precipitation_sum' ->> (t.n::integer - 1))::numeric(6, 1) as precipitation_mm,
        r.loaded_at
    from responses as r
    cross join lateral jsonb_array_elements_text(r.payload -> 'daily' -> 'time') with ordinality as t (day, n)

)

select distinct on (city, weather_date)
    city,
    weather_date,
    temp_max_c,
    temp_min_c,
    precipitation_mm,
    loaded_at
from days
order by city asc, weather_date asc, loaded_at desc
