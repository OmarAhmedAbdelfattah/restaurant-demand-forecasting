-- Every branch has a row for every item on every day, so lag features line up.

select
    count(*) as grid_rows,
    count(distinct sales_date) * count(distinct branch_id) * count(distinct item_id) as expected_rows
from {{ ref('fct_sales_daily') }}
having count(*) <> count(distinct sales_date) * count(distinct branch_id) * count(distinct item_id)
