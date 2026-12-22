select ingredient, reaction, report_quarter, cases::bigint, serious_cases::bigint, death_cases::bigint
from {{ source('raw', 'pair_counts') }}
