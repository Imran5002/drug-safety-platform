import pytest

from safety import contracts, ingest


def test_quarters_are_found_whatever_the_letter_case():
    base = 'href="https://fis.fda.gov/content/Exports/faers_ascii_'
    html = f'{base}2023Q4.zip" {base}2024q1.zip" {base}2022q1.zip" href="https://elsewhere.example/faers_ascii_2024q2.zip"'
    assert list(ingest.available(html)) == ["2023Q4", "2024Q1"]


def test_missing_column_is_rejected_and_new_column_is_not():
    good = "primaryid$caseid$pt"
    assert contracts.check_header("REAC", good + "$something_new\r\n")[-1] == "something_new"
    with pytest.raises(contracts.ContractBroken, match="pt"):
        contracts.check_header("REAC", "primaryid$caseid")


def test_truncated_file_is_rejected(monkeypatch):
    monkeypatch.delenv("SAFETY_SMALL_SAMPLE", raising=False)
    with pytest.raises(contracts.ContractBroken):
        contracts.check_rows("DEMO", 1200)
