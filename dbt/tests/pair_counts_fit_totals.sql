-- A pair cannot be reported more often than its drug, its reaction, or all cases together
select * from {{ ref('fct_drug_reaction') }}
where cases > ingredient_cases or cases > reaction_cases or serious_cases > cases or death_cases > serious_cases
   or ingredient_cases + reaction_cases - cases > all_cases
