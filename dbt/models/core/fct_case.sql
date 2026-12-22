{{ config(indexes=[{'columns': ['caseid'], 'unique': true}]) }}
-- One row per case at its latest version, with the reason it is or is not counted
select caseid, primaryid, version, event_date, first_received, report_quarter, sex, age_years::float8 as age_years,
    country, report_type, is_serious, is_death, suspect_count, is_counted, duplicate_of,
    case when is_withdrawn then 'withdrawn by FDA'
         when duplicate_of is not null then 'duplicate'
         when not is_usable then 'no usable drug or reaction'
         when has_too_many_suspects then 'too many suspects'
         else 'counted' end as status
from {{ source('raw', 'cases') }}
