select ingredient, sum(cases) as cases, min(report_quarter) as first_quarter, max(report_quarter) as last_quarter
from {{ ref('stg_ingredient_counts') }} group by 1
