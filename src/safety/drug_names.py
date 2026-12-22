"""Entity resolution: turn what reporters wrote into one name per active ingredient.

The FDA fills in an active ingredient for most drugs, but salts, brand qualifiers and suffixes split
one substance into many spellings, and some rows have no ingredient at all. Three steps, strictest first:

1. FDA ingredient    split combinations, then map each part to its RxNorm base ingredient, so
                     ESCITALOPRAM OXALATE and ESCITALOPRAM become one drug. If RxNorm does not know a
                     part, it is tried again without its salt.
2. Learned names     a product name with no ingredient takes the one the FDA gives that same name
                     elsewhere, if at least 90% of those rows agree.
3. RxNorm exact      otherwise the name must match an RxNorm name exactly.

Labels such as VITAMINS or COSMETICS name no particular substance and are left out. Everything else stays unresolved. RxNorm's "approximate" search is deliberately not used: it turns
Novalgin (metamizole) into acetaminophen, and a wrong drug is worse than a missing one.
"""
import csv
import logging
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .config import LAKE, REFERENCE, RXNAV
from .spark import replace_table

log = logging.getLogger(__name__)
CACHE = REFERENCE / "rxnorm_ingredients.csv"
MIN_AGREEMENT, MIN_SEEN = 0.9, 3
FORM = re.compile(r"\b(TABLETS?|CAPSULES?|INJECTION|SOLUTION|CREAM|OINTMENT|ORAL|FILM[- ]COATED|UNKNOWN|"
                  r"\d+([.,]\d+)?\s*(MG|MCG|UG|G|ML|IU|%)(/\S+)?)(?=\W|$)")

SALT = re.compile(r"(\s+(DL-)?(SODIUM|POTASSIUM|CALCIUM|MAGNESIUM|LYSINE|ANHYDROUS|MONOHYDRATE|DIHYDRATE|TRIHYDRATE|"
                  r"HYDRATE|HYDROCHLORIDE|DIHYDROCHLORIDE|HCL|HYDROBROMIDE|SULFATE|PHOSPHATE|DIPHOSPHATE|ACETATE|"
                  r"FUMARATE|MALEATE|TARTRATE|CITRATE|MESYLATE|BESYLATE|TOSYLATE|SUCCINATE|NITRATE|PALMITATE))+$")
NOT_SPECIFIC = {
    "VITAMINS", "MINERALS", "HERBALS", "DIETARY SUPPLEMENT", "UNSPECIFIED INGREDIENT", "DEVICE", "COSMETICS", "SOAP",
    "PROBIOTICS NOS", "ELECTROLYTES NOS", "AMINO ACIDS", "CARBOHYDRATES", "INVESTIGATIONAL PRODUCT", "RADIATION THERAPY",
    "BOVINE", "HUMAN RECOMBINANT", "ETHANOL TREATED", "FORMALDEHYDE INACTIVATED", "FIBER", "VITAMIN B COMPLEX",
}


def normalize(name: str | None) -> str | None:
    """Upper case, no dose or form words, single spaces, no trailing punctuation."""
    if not name:
        return None
    s = FORM.sub(" ", name.upper().replace("\\", "\\ "))
    s = re.sub(r"[\s_]+", " ", s.replace("\\ ", "\\")).strip(" .,;:-/*")
    return s or None


def split_ingredients(text: str | None) -> list[str]:
    """'A\\B' -> [A, B]. 'TYLENOL (ACETAMINOPHEN)' -> [ACETAMINOPHEN]."""
    parts = []
    for p in (text or "").split("\\"):
        inner = re.fullmatch(r"[^()]+\(([^()]{4,})\)", p.strip())
        n = normalize(inner.group(1) if inner else p)
        if n and n not in parts:
            parts.append(n)
    return parts


class RxNorm:
    """Exact lookups with a file cache, paced below the service limit of 20 requests a second."""

    def __init__(self, cache: Path = CACHE, get=None, per_second: float = 15):
        self.path, self.names, self.gap = cache, {}, 1 / per_second
        self.lock, self.next_call = threading.Lock(), 0.0
        self.get = get or self._get
        if cache.exists():
            with open(cache, newline="", encoding="utf-8") as f:
                self.names = {r["name"]: [x for x in r["ingredients"].split("|") if x] for r in csv.DictReader(f)}

    def _get(self, url: str, params: dict) -> dict:
        for n in range(5):
            with self.lock:
                now = time.monotonic()
                wait, self.next_call = max(0.0, self.next_call - now), max(now, self.next_call) + self.gap
            time.sleep(wait)
            try:
                r = requests.get(f"{RXNAV}/{url}", params=params, timeout=30)
                if r.status_code == 200:
                    return r.json()
            except requests.RequestException:
                pass
            time.sleep(2 ** n)
        raise RuntimeError(f"RxNorm did not answer for {url} {params}")

    def lookup(self, name: str) -> list[str]:
        """Base ingredients for an exact (case and punctuation insensitive) RxNorm name."""
        ids = self.get("rxcui.json", {"name": name, "search": 2}).get("idGroup", {}).get("rxnormId") or []
        found = set()
        for rxcui in ids[:3]:
            group = self.get(f"rxcui/{rxcui}/related.json", {"tty": "IN"})["relatedGroup"]
            for g in group.get("conceptGroup") or []:
                found |= {c["name"].lower() for c in g.get("conceptProperties") or []}
            if found:
                break
        return sorted(found)

    def resolve(self, names: list[str]) -> None:
        """Look up names not seen before and add them to the cache file."""
        new = [n for n in dict.fromkeys(names) if n not in self.names]
        if not new:
            return
        log.info("asking RxNorm about %d names", len(new))
        with ThreadPoolExecutor(6) as pool:
            for i, (n, found) in enumerate(zip(new, pool.map(self.lookup, new)), 1):
                self.names[n] = found
                if i % 1000 == 0:
                    self.save()
        self.save()

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.path, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f, lineterminator="\n")
            w.writerow(["name", "ingredients"])
            w.writerows((n, "|".join(v)) for n, v in sorted(self.names.items()))


def without_salt(part: str) -> str:
    return SALT.sub("", part)


def to_base(text: str | None, rx: RxNorm) -> list[str]:
    """Base ingredients for an FDA ingredient string. A part RxNorm does not know keeps its own name."""
    out = []
    for part in split_ingredients(text):
        if part in NOT_SPECIFIC or re.fullmatch(r"[\d\W]*(MPA\.S)?", part):
            continue
        base = without_salt(part)
        for name in rx.names.get(part) or rx.names.get(base) or [base.lower()]:
            if name not in out:
                out.append(name)
    return sorted(out)


def exact_match(name_key: str | None, rx: RxNorm) -> list[str]:
    """One or two letter names are too vague: RxNorm reads "D" as aspartic acid."""
    if not name_key or len(name_key) < 3 or name_key in NOT_SPECIFIC:
        return []
    return rx.names.get(name_key, [])


def learned_names(drugs: DataFrame) -> DataFrame:
    """Product names whose FDA ingredient is nearly always the same, counted in report rows."""
    n = drugs.where("name_key IS NOT NULL AND active_ingredient IS NOT NULL").groupBy(
        "name_key", "active_ingredient").agg(F.sum("rows").alias("count"))
    w = Window.partitionBy("name_key")
    return (n.withColumn("total", F.sum("count").over(w))
            .withColumn("rank", F.row_number().over(w.orderBy(F.desc("count"), "active_ingredient")))
            .where((F.col("rank") == 1) & (F.col("total") >= MIN_SEEN) & (F.col("count") / F.col("total") >= MIN_AGREEMENT))
            .select("name_key", F.col("active_ingredient").alias("learned")))


def distinct_drugs(spark: SparkSession, lake: Path) -> DataFrame:
    key = F.udf(normalize)
    d = spark.read.format("delta").load(str(lake / "case_drugs"))
    return d.groupBy("drug_name", "active_ingredient").agg(F.count("*").alias("rows")).withColumn("name_key", key("drug_name"))


def run(spark: SparkSession, lake: Path = LAKE, rx: RxNorm | None = None, min_rows_to_ask: int = 20) -> dict:
    """Write drug_name_map: (drug_name, active_ingredient) -> list of base ingredients and the method used."""
    rx = rx or RxNorm()
    d = distinct_drugs(spark, lake).cache()
    known = learned_names(d)
    pairs = d.join(known, "name_key", "left").select("drug_name", "active_ingredient", "name_key", "learned", "rows").collect()

    # Rare strings are not worth a request each; they keep the name the FDA gave.
    weight: dict[str, int] = {}
    for r in pairs:
        source = split_ingredients(r.active_ingredient or r.learned) or ([r.name_key] if r.name_key else [])
        for part in source:
            weight[part] = weight.get(part, 0) + r.rows
    ask = [n for n, k in sorted(weight.items(), key=lambda x: -x[1]) if k >= min_rows_to_ask]
    rx.resolve(ask)
    rx.resolve([without_salt(n) for n in ask if not rx.names[n] and SALT.search(n)])

    out = []
    for r in pairs:
        if r.active_ingredient:
            found, method = to_base(r.active_ingredient, rx), "fda_ingredient"
        elif r.learned:
            found, method = to_base(r.learned, rx), "learned_name"
        else:
            found, method = exact_match(r.name_key, rx), "rxnorm_exact"
        out.append((r.drug_name, r.active_ingredient, found, method if found else "unresolved", r.rows))
    d.unpersist()
    df = spark.createDataFrame(out, "drug_name string, active_ingredient string, ingredients array<string>, method string, rows long")
    replace_table(df.coalesce(2), str(lake / "drug_name_map"))
    stats: dict[str, int] = {}
    for *_, method, rows in out:
        stats[method] = stats.get(method, 0) + rows
    log.info("drug rows by method: %s", stats)
    return stats
