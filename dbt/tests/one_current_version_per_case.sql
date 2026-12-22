select caseid from {{ ref('dim_case_version') }} group by caseid
having count(*) filter (where is_current) <> 1 or bool_or(valid_to < valid_from)
