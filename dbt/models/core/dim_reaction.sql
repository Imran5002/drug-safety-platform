-- MedDRA has no flag for "this is not a side effect", so terms about handling, devices, dosing and
-- treatment response are recognised by wording, and the rest come from the not_a_reaction list.
with terms as (
    select reaction, sum(cases) as cases from {{ ref('stg_reaction_counts') }} group by 1
),
labelled as (
    select t.reaction, t.cases, coalesce(n.category, case
        when t.reaction ~* '\m(devices?|needle issue|syringe issue)\M' then 'device'
        when t.reaction ~* '\m(products?|medication errors?|prescription|off label|intentional misuse|insurance|circumstance)\M' then 'product use'
        when t.reaction ~* '\m(doses?|overdose|underdose|dosage)\M' then 'product use'
        when t.reaction ~* '\mexposure\M' then 'exposure'
        when t.reaction ~* '\m(therapeutic response|therapy|treatment)\M' then 'lack of effect'
        when t.reaction in ('Unevaluable event', 'Surgery', 'Immunisation', 'Corrective lens user') then 'no reaction'
        else 'clinical' end) as category
    from terms t left join {{ ref('not_a_reaction') }} n using (reaction)
)
select reaction, category, category = 'clinical' as is_clinical, cases from labelled
