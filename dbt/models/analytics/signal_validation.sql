-- The fixed reference list against what the data says. Pairs seen in fewer than three cases have no
-- statistics and count as "not flagged".
select p.ingredient, p.reaction, p.is_known_effect, coalesce(s.cases, 0) as cases,
    s.ror, s.ror_low, s.ror_high, s.ic, s.ic_low, coalesce(s.is_disproportionate, false) as is_flagged,
    i.ingredient is not null as is_ingredient_present
from {{ ref('reference_pairs') }} p
left join {{ ref('safety_signals') }} s using (ingredient, reaction)
left join {{ ref('dim_ingredient') }} i using (ingredient)
