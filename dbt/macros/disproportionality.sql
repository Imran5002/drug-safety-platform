{# Safety signal statistics for a 2x2 table of reports.

                     reaction    other reactions
   drug                 a              b
   all other drugs      c              d

   PRR   share of the drug's reports with the reaction, over the same share for other drugs
   ROR   the same comparison as odds, with a 95% confidence interval
   IC    log2 of observed over expected, shrunk towards 0 when there are few reports (Norén 2013)
#}
{% macro disproportionality(a, drug_total, reaction_total, all_cases) %}
    {%- set b = '(' ~ drug_total ~ ' - ' ~ a ~ ')::numeric' -%}
    {%- set c = '(' ~ reaction_total ~ ' - ' ~ a ~ ')::numeric' -%}
    {%- set d = '(' ~ all_cases ~ ' - ' ~ drug_total ~ ' - ' ~ reaction_total ~ ' + ' ~ a ~ ')::numeric' -%}
    {%- set ror = '(' ~ a ~ ' * ' ~ d ~ ' / nullif(' ~ b ~ ' * ' ~ c ~ ', 0))::float8' -%}
    {%- set se = 'sqrt(1.0 / ' ~ a ~ ' + 1.0 / nullif(' ~ b ~ ', 0) + 1.0 / nullif(' ~ c ~ ', 0) + 1.0 / nullif(' ~ d ~ ', 0))::float8' -%}
    {%- set expected = '(' ~ drug_total ~ '::float8 * ' ~ reaction_total ~ ' / ' ~ all_cases ~ ')' -%}
    {{ expected }}                                                             as expected_cases,
    (({{ a }}::float8 / {{ drug_total }}) / nullif({{ c }} / nullif({{ all_cases }} - {{ drug_total }}, 0), 0)::float8) as prr,
    {{ ror }}                                                                  as ror,
    {{ ror }} * exp(-1.96 * {{ se }})                                          as ror_low,
    {{ ror }} * exp(1.96 * {{ se }})                                           as ror_high,
    (ln(({{ a }} + 0.5) / ({{ expected }} + 0.5)) / ln(2.0))::float8           as ic,
    (ln(({{ a }} + 0.5) / ({{ expected }} + 0.5)) / ln(2.0))::float8
        - 3.3 * power({{ a }} + 0.5, -0.5)::float8 - 2 * power({{ a }} + 0.5, -1.5)::float8 as ic_low
{% endmacro %}
