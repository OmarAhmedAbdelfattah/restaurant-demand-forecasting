select distinct
    calendar_date as date_day,
    extract(year from calendar_date)::integer as calendar_year,
    to_char(calendar_date, 'YYYY-MM') as month_key,
    to_char(calendar_date, 'Mon YYYY') as month_label,
    date_trunc('month', calendar_date)::date as month_start,
    date_trunc('week', calendar_date)::date as week_start,
    day_of_week,
    to_char(calendar_date, 'Dy') as day_name,
    is_holiday,
    holiday_name,
    is_ramadan,
    is_eid_al_fitr
from {{ ref('int_calendar__daily') }}
