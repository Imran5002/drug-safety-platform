"""How often does each way of reading a drug name give the right ingredient?

Rows where the FDA supplies the ingredient act as an answer key. For a random sample of product names
from the newest quarter the ingredient is hidden, each method predicts it from the name alone, and
"learned names" may only use earlier quarters. RxNorm's approximate search is measured too, although
the pipeline does not use it, because the decision to leave it out should rest on a number.

Real gaps are harder than this sample: names the FDA could not code are the unusual ones.
"""
import csv
import logging
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .config import LAKE, REFERENCE
from .drug_names import RxNorm, exact_match, learned_names, normalize, to_base

log = logging.getLogger(__name__)
SAMPLE, SEED = 1000, 2026


def approximate(name: str, rx: RxNorm) -> list[str]:
    hits = rx.get("approximateTerm.json", {"term": name, "maxEntries": 1})["approximateGroup"].get("candidate") or []
    if not hits:
        return []
    group = rx.get(f"rxcui/{hits[0]['rxcui']}/related.json", {"tty": "IN"}).get("relatedGroup", {})
    return sorted({c["name"].lower() for g in group.get("conceptGroup") or [] for c in g.get("conceptProperties") or []})


def score(answers: list[tuple[list[str], list[str]]]) -> tuple[float, float]:
    """(share of names answered, share of answers that are right)"""
    given = [(p, t) for p, t in answers if p]
    return len(given) / len(answers), sum(p == t for p, t in given) / max(len(given), 1)


def run(spark: SparkSession, lake: Path = LAKE) -> list[dict]:
    d = spark.read.format("delta").load(str(lake / "case_drugs")).where("active_ingredient IS NOT NULL")
    newest = d.agg(F.max("quarter")).first()[0]
    key = F.udf(normalize)
    counts = d.groupBy("quarter", "drug_name", "active_ingredient").agg(F.count("*").alias("rows")).withColumn(
        "name_key", key("drug_name")).where("name_key IS NOT NULL").cache()
    learned = {r.name_key: r.learned for r in learned_names(counts.where(F.col("quarter") < newest)).collect()}
    # The usual FDA ingredient for each name in the newest quarter is the answer key
    truth: dict[str, tuple[int, str]] = {}
    for r in counts.where(F.col("quarter") == newest).orderBy("name_key", "active_ingredient").collect():
        if r.rows > truth.get(r.name_key, (0, ""))[0]:
            truth[r.name_key] = (r.rows, r.active_ingredient)
    names = spark.createDataFrame([(n,) for n in sorted(truth)], "n string").orderBy(F.xxhash64("n", F.lit(SEED))).limit(SAMPLE)
    names = [r.n for r in names.collect()]

    rx = RxNorm()
    rx.resolve(names)
    guess = {n: approximate(n, rx) for n in names}
    methods = {
        "Learned names": lambda n: to_base(learned.get(n), rx),
        "RxNorm exact": lambda n: exact_match(n, rx),
        "Learned, then exact (used)": lambda n: to_base(learned.get(n), rx) or exact_match(n, rx),
        "RxNorm approximate (not used)": lambda n: guess[n],
    }
    rows = []
    for method, f in methods.items():
        answered, right = score([(f(n), to_base(truth[n][1], rx)) for n in names if to_base(truth[n][1], rx)])
        rows.append({"method": method, "names_tested": len(names), "answered_pct": round(100 * answered, 1),
                     "correct_pct": round(100 * right, 1)})
        log.info("%s", rows[-1])
    with open(REFERENCE / "name_matching_accuracy.csv", "w", newline="") as f:
        w = csv.DictWriter(f, rows[0].keys(), lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
    return rows
