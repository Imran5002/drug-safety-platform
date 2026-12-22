select reaction, report_quarter, cases::bigint from {{ source('raw', 'reaction_counts') }}
