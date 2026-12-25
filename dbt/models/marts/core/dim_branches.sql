select distinct on (branch_id)
    branch_id,
    branch_name,
    city,
    min(business_date) over (partition by branch_id) as first_business_date
from {{ ref('stg_pos__orders') }}
order by branch_id asc, created_at desc
