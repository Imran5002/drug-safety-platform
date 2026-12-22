{{ config(indexes=[{'columns': ['ingredient', 'reaction'], 'unique': true}]) }}
-- A signal means "reported together more often than expected". It is a reason to look closer, not
-- evidence that the drug causes the reaction, and it says nothing about how common the reaction is.
with stats as (
    select ingredient, reaction, cases, serious_cases, death_cases, ingredient_cases, reaction_cases,
        {{ disproportionality('cases', 'ingredient_cases', 'reaction_cases', 'all_cases') }}
    from {{ ref('fct_drug_reaction') }}
),
treated_for as (
    -- "Migraine" reported with a migraine drug is usually the disease, not a side effect
    select ingredient, indication as reaction, cases as indication_cases
    from {{ source('raw', 'indication_counts') }}
)
select s.*, r.category as reaction_category, r.is_clinical,
    coalesce(t.indication_cases, 0)                                       as indication_cases,
    coalesce(t.indication_cases::float8 / s.ingredient_cases, 0) >= 0.01  as is_treated_condition,
    s.cases >= 5 and s.ror_low > 1                                        as is_disproportionate,
    s.cases >= 5 and s.ror_low > 1 and r.is_clinical
        and coalesce(t.indication_cases::float8 / s.ingredient_cases, 0) < 0.01 as is_signal
from stats s
join {{ ref('dim_reaction') }} r using (reaction)
left join treated_for t using (ingredient, reaction)
