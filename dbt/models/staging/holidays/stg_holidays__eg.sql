select distinct on (holiday_date)
    (h.value ->> 'date')::date as holiday_date,
    h.value ->> 'name' as holiday_name,
    h.value ->> 'localName' as local_name
from {{ source('raw', 'public_holidays') }} as r
cross join lateral jsonb_array_elements(r.payload -> 'holidays') as h
order by holiday_date asc, r._loaded_at desc
