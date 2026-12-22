import pytest

from safety import drug_names as dn

KNOWN = {"ESCITALOPRAM OXALATE": ["escitalopram"], "ESCITALOPRAM": ["escitalopram"], "PANTOPRAZOLE": ["pantoprazole"],
         "ACETAMINOPHEN": ["acetaminophen"], "D": ["aspartic acid"], "PERCOCET": ["acetaminophen", "oxycodone"]}


@pytest.fixture
def rx(tmp_path):
    r = dn.RxNorm(tmp_path / "cache.csv", get=lambda *a: pytest.fail("no network in tests"))
    r.names = dict(KNOWN)
    return r


@pytest.mark.parametrize("text,clean", [("Tylenol 500 mg tablets", "TYLENOL"), ("  ELIQUIS. ", "ELIQUIS"),
                                        ("ORALAIR", "ORALAIR"), ("ORAL", None), (None, None)])
def test_normalize(text, clean):
    assert dn.normalize(text) == clean


def test_salts_and_brand_wrappers_become_one_ingredient(rx):
    assert dn.to_base("ESCITALOPRAM OXALATE", rx) == dn.to_base("ESCITALOPRAM", rx) == ["escitalopram"]
    assert dn.to_base("TYLENOL (ACETAMINOPHEN)", rx) == ["acetaminophen"]
    assert dn.to_base("PANTOPRAZOLE MAGNESIUM", rx) == ["pantoprazole"]      # salt unknown to RxNorm


def test_combinations_are_split_and_unknown_parts_kept(rx):
    assert dn.to_base("ACETAMINOPHEN\\NEWDRUG", rx) == ["acetaminophen", "newdrug"]


def test_labels_that_are_not_drugs_are_dropped(rx):
    assert dn.to_base("VITAMINS\\ESCITALOPRAM", rx) == ["escitalopram"]
    assert dn.to_base("COSMETICS", rx) == []


def test_very_short_names_are_not_guessed(rx):
    assert dn.exact_match("D", rx) == []
    assert dn.exact_match("PERCOCET", rx) == ["acetaminophen", "oxycodone"]


def test_cache_survives_a_restart(tmp_path):
    answers = {"rxcui.json": {"idGroup": {"rxnormId": ["1"]}},
               "rxcui/1/related.json": {"relatedGroup": {"conceptGroup": [{"conceptProperties": [{"name": "Aspirin"}]}]}}}
    calls = []
    a = dn.RxNorm(tmp_path / "c.csv", get=lambda u, p: calls.append(u) or answers[u])
    a.resolve(["ASPIRIN"])
    b = dn.RxNorm(tmp_path / "c.csv", get=lambda *x: pytest.fail("should come from the cache"))
    b.resolve(["ASPIRIN"])
    assert b.names["ASPIRIN"] == ["aspirin"] and len(calls) == 2
