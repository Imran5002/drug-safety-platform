select step, name, cases from {{ source('raw', 'funnel') }}
