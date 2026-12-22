"""What each FDA file must look like. A file that breaks its contract never reaches the lake."""
import os

REQUIRED = {
    "DEMO": ["primaryid", "caseid", "caseversion", "event_dt", "init_fda_dt", "fda_dt", "rept_cod", "age",
             "age_cod", "sex", "occp_cod", "occr_country"],
    "DRUG": ["primaryid", "caseid", "drug_seq", "role_cod", "drugname", "prod_ai"],
    "REAC": ["primaryid", "caseid", "pt"],
    "OUTC": ["primaryid", "caseid", "outc_cod"],
    "INDI": ["primaryid", "caseid", "indi_drug_seq", "indi_pt"],
}
# A real quarter is far above these. Falling below means a truncated or wrong file.
MIN_ROWS = {"DEMO": 100_000, "DRUG": 400_000, "REAC": 300_000, "OUTC": 50_000, "INDI": 200_000}


class ContractBroken(ValueError):
    pass


def check_header(table: str, header: str) -> list[str]:
    """Return the file's columns. New columns are fine; missing ones are not."""
    columns = [c.strip().lower() for c in header.lstrip("\ufeff").rstrip("\r\n").split("$")]
    missing = [c for c in REQUIRED[table] if c not in columns]
    if missing:
        raise ContractBroken(f"{table}: missing columns {missing}, found {columns}")
    return columns


def check_rows(table: str, rows: int, minimum: dict | None = None) -> None:
    if minimum is None:       # CI runs on a small invented sample
        minimum = {} if os.environ.get("SAFETY_SMALL_SAMPLE") else MIN_ROWS
    low = minimum.get(table, 0)
    if rows < low:
        raise ContractBroken(f"{table}: {rows:,} rows, expected at least {low:,}")
