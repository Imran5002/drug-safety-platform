select method, count(*) as spellings, sum(rows)::bigint as report_rows,
    sum(rows) / sum(sum(rows)) over ()  as share_of_rows
from {{ source('raw', 'drug_name_map') }} group by 1
