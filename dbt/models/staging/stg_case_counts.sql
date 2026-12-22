select report_quarter, cases::bigint from {{ source('raw', 'case_counts') }}
