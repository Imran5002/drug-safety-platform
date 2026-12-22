"""Runs the real Spark jobs on small invented quarters."""
import pytest
from make_sample import report, write_quarter

from safety import cases, clean, drug_names

NO_MINIMUM = {}


@pytest.fixture
def world(spark, tmp_path):
    landing, lake = tmp_path / "landing", tmp_path / "lake"
    rx = drug_names.RxNorm(tmp_path / "c.csv", get=lambda *a: {"idGroup": {}})

    def run():
        clean.run(spark, landing, lake, NO_MINIMUM)
        drug_names.run(spark, lake, rx, min_rows_to_ask=10**9)
        return cases.run(spark, lake, min_pair_cases=1)

    def rows(name):
        return spark.read.format("delta").load(str(lake / name)).collect()
    return landing, run, rows


def test_only_the_latest_version_counts(world):
    landing, run, rows = world
    write_quarter(landing, "2026Q1", [report(1, 1, "20260110", reactions=("Rash",))])
    write_quarter(landing, "2026Q2", [report(1, 2, "20260410", reactions=("Fever",))])
    s = run()
    assert (s["report_versions"], s["distinct_cases"], s["counted"]) == (2, 1, 1)
    assert [(r.reaction, r.cases) for r in rows("pair_counts")] == [("Fever", 1)]


def test_withdrawn_case_is_dropped_but_a_resubmitted_one_is_kept(world):
    landing, run, rows = world
    write_quarter(landing, "2026Q1", [report(1), report(2, sex="M")], deleted=[2])
    write_quarter(landing, "2026Q2", [report(2, 2, "20260410", sex="M"), report(3, age="30")], deleted=[1])
    run()
    assert {r.caseid: r.is_counted for r in rows("cases")} == {1: False, 2: True, 3: True}


def test_duplicates_need_every_field_to_match(world):
    landing, run, rows = world
    write_quarter(landing, "2026Q1", [
        report(1), report(2),                          # the same event under two case numbers
        report(3, reactions=("Nausea", "Rash")),       # one more reaction
        report(4, event="202601"), report(5, event="202601"),   # no full event date: never merged
        report(6, age=""), report(7, age="")])
    run()
    assert {r.caseid: r.duplicate_of for r in rows("cases") if r.duplicate_of} == {2: 1}


def test_only_suspect_drugs_make_pairs(world):
    landing, run, rows = world
    write_quarter(landing, "2026Q1", [report(1, drugs=(("PS", "A", "DRUGA"), ("C", "B", "DRUGB"), ("SS", "X", "DRUGA\\DRUGC")))])
    run()
    assert {r.ingredient for r in rows("pair_counts")} == {"druga", "drugc"}


def test_reports_with_a_long_suspect_list_are_not_counted(world):
    landing, run, rows = world
    many = tuple(("SS", f"DRUG{i}", f"DRUG{i}") for i in range(11))
    write_quarter(landing, "2026Q1", [report(1, drugs=many), report(2, drugs=many[:10], sex="M")])
    s = run()
    assert (s["too_many_suspects"], s["counted"]) == (1, 1)
    assert {r.cases for r in rows("pair_counts")} == {1}


def test_missing_ingredient_is_learned_from_other_rows(world):
    landing, run, rows = world
    named = [report(i, age=str(20 + i), drugs=(("PS", "BRANDX 10 MG", "DRUGX"),)) for i in range(5)]
    write_quarter(landing, "2026Q1", named + [report(99, drugs=(("PS", "BrandX", ""),)), report(98, drugs=(("PS", "MYSTERY", ""),))])
    run()
    assert {r.drug_name: (r.ingredients, r.method) for r in rows("drug_name_map")} == {
        "BRANDX 10 MG": (["drugx"], "fda_ingredient"), "BRANDX": (["drugx"], "learned_name"), "MYSTERY": ([], "unresolved")}


def test_ages_and_partial_dates(world):
    landing, run, rows = world
    write_quarter(landing, "2026Q1", [report(1, age="6", unit="DEC"), report(2, age="18", unit="MON"),
                                      report(3, age="999"), report(4, event="2026")])
    run()
    got = {r.caseid: r for r in rows("case_versions")}
    assert [got[i].age_years for i in (1, 2, 3)] == [60, 1.5, None]
    assert got[4].event_date is None and got[1].event_date is not None


def test_rerun_changes_nothing_and_a_reissued_quarter_replaces_itself(world, spark):
    landing, run, rows = world
    write_quarter(landing, "2026Q1", [report(1), report(2, sex="M")])
    first = run()
    assert run() == first
    write_quarter(landing, "2026Q1", [report(1)])
    assert run()["report_versions"] == 1
