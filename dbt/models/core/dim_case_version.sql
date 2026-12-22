{{ config(indexes=[{'columns': ['caseid', 'valid_from']}]) }}
-- Slowly changing dimension, type 2: every version of a report with the dates it was the current one.
-- `where valid_from <= D and D < valid_to` gives what the FDA knew on day D.
select
    primaryid, caseid, version, valid_from,
    coalesce(lead(valid_from) over history, 'infinity'::date) as valid_to,
    lead(valid_from) over history is null                     as is_current,
    row_number() over history                                 as version_seen,
    sex, age_years::float8 as age_years, country, report_type, is_serious, is_death
from (
    -- the same version is occasionally published in two quarters
    -- a few later versions carry an earlier date; a version cannot be valid before the one it replaces
    select u.*, max(received) over (partition by caseid order by version) as valid_from
    from (select distinct on (caseid, version) * from {{ source('raw', 'case_versions') }}
          where received is not null
          order by caseid, version, quarter desc) u
) v
window history as (partition by caseid order by version)
