{{ config(indexes=[{'columns': ['ingredient', 'reaction'], 'unique': true}]) }}
-- One row per ingredient and reaction reported together in at least three cases
select p.ingredient, p.reaction, p.cases, p.serious_cases, p.death_cases,
    i.cases as ingredient_cases, r.cases as reaction_cases, n.cases as all_cases
from (select ingredient, reaction, sum(cases)::bigint as cases, sum(serious_cases)::bigint as serious_cases,
             sum(death_cases)::bigint as death_cases
      from {{ ref('stg_pair_counts') }} group by 1, 2) p
join {{ ref('dim_ingredient') }} i using (ingredient)
join {{ ref('dim_reaction') }} r using (reaction)
cross join (select sum(cases) as cases from {{ ref('stg_case_counts') }}) n
