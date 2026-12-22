-- a=10, b=90, c=20, d=880, worked by hand:
--   PRR = (10/100) / (20/900) = 4.5      ROR = (10*880) / (90*20) = 4.8889
--   SE = sqrt(1/10 + 1/90 + 1/20 + 1/880) = 0.4028, so the 95% interval is 2.2199 to 10.7666
--   expected = 100 * 30 / 1000 = 3       IC = log2(10.5 / 3.5) = 1.5850
with s as (
    select {{ disproportionality('a', 'n_drug', 'n_reaction', 'n_all') }}
    from (values (10::bigint, 100::bigint, 30::bigint, 1000::bigint)) t (a, n_drug, n_reaction, n_all)
)
select * from s
where abs(prr - 4.5) > 1e-4 or abs(ror - 4.8889) > 1e-4 or abs(ror_low - 2.2199) > 1e-4
   or abs(ror_high - 10.7666) > 1e-4 or abs(expected_cases - 3) > 1e-9 or abs(ic - 1.5850) > 1e-4
