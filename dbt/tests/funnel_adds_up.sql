-- Every distinct case must have exactly one status, and the counted ones must match the lake
with f as (select name, cases from {{ source('raw', 'funnel') }})
select * from (
    select (select count(*) from {{ ref('fct_case') }})                              as warehouse_cases,
           (select cases from f where name = 'distinct_cases')                      as lake_cases,
           (select count(*) from {{ ref('fct_case') }} where is_counted)             as warehouse_counted,
           (select cases from f where name = 'counted')                             as lake_counted,
           (select sum(cases) from {{ ref('stg_case_counts') }})                     as counted_by_quarter
) t
where warehouse_cases <> lake_cases or warehouse_counted <> lake_counted or lake_counted <> counted_by_quarter
