"""Settings shared by every step. Environment-specific values come from env vars."""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA = Path(os.environ.get("SAFETY_DATA_DIR", ROOT / "data"))
LANDING = DATA / "landing"        # FDA zip files, never modified
LAKE = DATA / "lake"              # Delta tables
REFERENCE = ROOT / "reference"    # small, versioned lookup files

FDA_PAGE = "https://fis.fda.gov/extensions/FPD-QDE-FAERS/FPD-QDE-FAERS.html"
RXNAV = "https://rxnav.nlm.nih.gov/REST"
FIRST_QUARTER = "2023Q1"

SUSPECT_ROLES = ["PS", "SS", "I"]   # primary suspect, secondary suspect, interacting
# Reports naming more suspects than this are left out of the counts. They are under 1% of cases, but every
# drug on them is paired with every reaction, which would give them almost half of all pairs.
MAX_SUSPECTS = 10
MIN_PAIR_CASES = 3                  # rarer drug-reaction pairs are not sent to the warehouse


def pg() -> dict:
    return {
        "host": os.environ.get("PGHOST", "localhost"),
        "port": int(os.environ.get("PGPORT", 5432)),
        "dbname": os.environ.get("PGDATABASE", "safety"),
        "user": os.environ.get("PGUSER", "safety"),
        "password": os.environ.get("PGPASSWORD", "safety"),
    }
