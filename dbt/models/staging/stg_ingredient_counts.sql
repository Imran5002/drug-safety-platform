select ingredient, report_quarter, cases::bigint from {{ source('raw', 'ingredient_counts') }}
