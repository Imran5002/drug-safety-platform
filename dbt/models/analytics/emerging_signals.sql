-- Pairs whose reporting rose: the last four quarters against everything before them.
-- The lowest plausible recent ratio must exceed the highest plausible earlier one.
-- News, new uses and new products also cause this, so each row is a question, not an answer.
with last_four as (
    select report_quarter from {{ ref('stg_case_counts') }} order by report_quarter desc limit 4
),
split as (
    select ingredient, reaction, report_quarter in (select report_quarter from last_four) as is_recent, sum(cases)::bigint as cases
    from {{ ref('stg_pair_counts') }} group by 1, 2, 3
),
by_ingredient as (
    select ingredient, report_quarter in (select report_quarter from last_four) as is_recent, sum(cases)::bigint as n
    from {{ ref('stg_ingredient_counts') }} group by 1, 2
),
by_reaction as (
    select reaction, report_quarter in (select report_quarter from last_four) as is_recent, sum(cases)::bigint as n
    from {{ ref('stg_reaction_counts') }} group by 1, 2
),
by_period as (
    select report_quarter in (select report_quarter from last_four) as is_recent, sum(cases)::bigint as n
    from {{ ref('stg_case_counts') }} group by 1
),
stats as (
    select s.ingredient, s.reaction, s.is_recent, s.cases, i.n as ingredient_cases,
        {{ disproportionality('s.cases', 'i.n', 'r.n', 'p.n') }}
    from split s
    join by_ingredient i using (ingredient, is_recent)
    join by_reaction r using (reaction, is_recent)
    join by_period p using (is_recent)
)
select n.ingredient, n.reaction, n.cases as recent_cases, o.cases as earlier_cases,
    n.ror as recent_ror, n.ror_low as recent_ror_low, o.ror as earlier_ror, o.ror_high as earlier_ror_high
from stats n
join stats o on o.ingredient = n.ingredient and o.reaction = n.reaction and not o.is_recent
join {{ ref('safety_signals') }} g on g.ingredient = n.ingredient and g.reaction = n.reaction
where n.is_recent and n.cases >= 30 and o.cases >= 5 and o.ingredient_cases >= 500
  and n.ror_low > 1 and n.ror_low > o.ror_high and g.is_clinical and not g.is_treated_condition
